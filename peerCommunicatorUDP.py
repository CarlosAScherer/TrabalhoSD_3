from socket import *
from xmlrpc.client import ServerProxy
from xmlrpc.server import SimpleXMLRPCServer
from queue import Queue
from constMP import *
import threading
import random
import time
import pickle
from requests import get
from replicatedBank import apply_transaction, create_transaction
from functools import cmp_to_key

PEERS = []
RETRANSMIT_INTERVAL = 0.5
protocolCondition = threading.Condition()
readyPeers = set()
readyAcks = set()
acknowledgedBySequence = {}
outgoingComplete = threading.Event()
startRequests = Queue()
# Vector clock incremented for local sends and updated when DATA frames arrive.
sentVectorClock = [0] * N
receivedVectorClock = [0] * N
# Protects both clocks because sends and UDP handling run in different threads.
vectorClockLock = threading.Lock()

# UDP socket for both sending and receiving messages and acknowledgements.
recvSocket = socket(AF_INET, SOCK_DGRAM)
# Allow immediate reuse of the port after closing
recvSocket.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
recvSocket.bind(('0.0.0.0', PEER_UDP_PORT))


def compareVectorClocks(left, right):
  # Causal timestamps are compared component by component.
  leftClock = list(left[5]) if len(left) >= 6 else [0] * N
  rightClock = list(right[5]) if len(right) >= 6 else [0] * N

  leftBeforeRight = all(
    leftClock[index] <= rightClock[index] for index in range(N)
  ) and leftClock != rightClock
  rightBeforeLeft = all(
    rightClock[index] <= leftClock[index] for index in range(N)
  ) and leftClock != rightClock

  if leftBeforeRight:
    return -1
  if rightBeforeLeft:
    return 1

  # Concurrent timestamps use the same deterministic tie-break on every peer.
  leftKey = (sum(leftClock), tuple(leftClock), left[1])
  rightKey = (sum(rightClock), tuple(rightClock), right[1])
  if leftKey < rightKey:
    return -1
  if leftKey > rightKey:
    return 1
  return 0


def get_public_ip():
  ipAddr = get('https://api.ipify.org').content.decode('utf8')
  print('My public IP address is: {}'.format(ipAddr))
  return ipAddr

# Function to register this peer with the group manager
def registerWithGroupManager():
  ipAddr = get_public_ip()
  print('Connecting to group manager: ', (GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT))
  with ServerProxy(
    'http://{}:{}/'.format(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT), allow_none=True
  ) as client:
    print('Registering with group manager: ', ipAddr, PEER_UDP_PORT)
    client.register_peer(ipAddr, PEER_UDP_PORT)

def getListOfPeers():
  print('Connecting to group manager: ', (GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT))
  with ServerProxy(
    'http://{}:{}/'.format(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT), allow_none=True
  ) as client:
    print('Getting list of peers from group manager')
    peers = client.get_peers()
    print('Got list of peers: ', peers)
    return peers

class MsgHandler(threading.Thread):
  def __init__(self, sock, nMsgs):
    threading.Thread.__init__(self)
    self.sock = sock
    self.nMsgs = nMsgs

  def run(self):
    global receivedVectorClock
    print('Handler is ready. Waiting for the handshakes...')

    logList = []
    bankBalance = BANK_INITIAL_BALANCE
    acceptedWithdrawals = 0
    rejectedWithdrawals = 0

    reorderBuffer = {peerId: {} for peerId in range(N)}
    # Sequence numbers alone are local to their sender, so track (sender, sequence)
    # when suppressing duplicate UDP deliveries.
    receivedMessages = set()
    deliveryRound = 0

    while deliveryRound < self.nMsgs or not outgoingComplete.is_set():
      try:
        msgPack, addr = self.sock.recvfrom(2048)
      except timeout:
        continue

      msg = pickle.loads(msgPack)
      if msg[0] == 'READY':
        senderId = msg[1]
        with protocolCondition:
          readyPeers.add(senderId)
          protocolCondition.notify_all()
        self.sock.sendto(pickle.dumps(('READY_ACK', myself, senderId)), addr)
        if len(readyPeers) == N:
          print('Secondary Thread: Received all handshakes.')
      elif msg[0] == 'READY_ACK':
        if msg[2] == myself:
          with protocolCondition:
            readyAcks.add(msg[1])
            protocolCondition.notify_all()
      elif msg[0] == 'ACK':
        if msg[2] == myself:
          with protocolCondition:
            # ACK frames identify the exact sender/sequence being acknowledged.
            if len(msg) >= 5:
              ackKey = (msg[3], msg[4])
            else:
              ackKey = (myself, msg[3])
            if ackKey in acknowledgedBySequence:
              acknowledgedBySequence[ackKey].add(msg[1])
              protocolCondition.notify_all()
      elif msg[0] == 'DATA':
        senderId, sequence = msg[1], msg[2]
        # Defensively accept older or malformed frames that do not contain a clock.
        vectorClock = msg[5] if len(msg) >= 6 else [0] * N
        if len(vectorClock) != N:
          vectorClock = (list(vectorClock) + [0] * N)[:N]
        else:
          vectorClock = list(vectorClock)
        self.sock.sendto(
          pickle.dumps(('ACK', myself, senderId, senderId, sequence)),
          addr
        )

        messageKey = (senderId, sequence)
        # Ignore repeated and out-of-range DATA frames.
        if sequence >= self.nMsgs or messageKey in receivedMessages:
          continue
        receivedMessages.add(messageKey)

        with vectorClockLock:
          # Receiving a DATA frame establishes knowledge of its vector clock.
          receivedVectorClock = [
            max(receivedVectorClock[index], vectorClock[index])
            for index in range(N)
          ]

        # The round barrier gives every receiver the same candidate set.
        # Vector clocks are attached to every candidate and break causality
        # deterministically with the sender ID.
        reorderBuffer[senderId][sequence] = msg
        # A round becomes deliverable only after one message from every sender
        # has arrived; this prevents peers from choosing different local subsets.
        while (
          deliveryRound < self.nMsgs
          and all(deliveryRound in reorderBuffer[peerId] for peerId in range(N))
        ):
          candidates = [
            reorderBuffer[peerId].pop(deliveryRound)
            for peerId in range(N)
          ]
          # Sorting is deterministic, so all peers deliver the same total order.
          candidates.sort(key=cmp_to_key(compareVectorClocks))

          for deliveredMsg in candidates:
            deliveredSender = deliveredMsg[1]
            action, amount = deliveredMsg[3], deliveredMsg[4]
            deliveredVectorClock = (
              deliveredMsg[5] if len(deliveredMsg) >= 6 else [0] * N
            )
            bankBalance, accepted = apply_transaction(
              bankBalance, (action, amount)
            )
            if action == 'WITHDRAW':
              if accepted:
                acceptedWithdrawals += 1
              else:
                rejectedWithdrawals += 1
            delivered = (
              deliveredSender,
              deliveryRound,
              action,
              amount,
              accepted,
            )
            print(
              'Delivered {} of {} from process {}: {}'.format(
                action, amount, deliveredSender,
                'accepted' if accepted else 'rejected'
              )
            )
            logList.append(delivered)

            with vectorClockLock:
              # Delivery is an event, so merge the delivered message timestamp
              # into the receiver's local vector clock as well.
              deliveredVectorClock = list(deliveredVectorClock)
              receivedVectorClock = [
                max(receivedVectorClock[index], deliveredVectorClock[index])
                for index in range(N)
              ]

          deliveryRound += 1

    # Write log file
    with open('logfile'+str(myself)+'.log', 'w') as logFile:
      logFile.write(str(logList))
    
    # Reporta a ordem de entrega e o estado bancário para comparar as réplicas.
    print('Sending the list of messages to the server for comparison...')
    with ServerProxy(
      'http://{}:{}/'.format(SERVER_ADDR, COMPARISON_RPC_PORT), allow_none=True
    ) as client:
      client.report_log(
        myself,
        logList,
        {
          'balance': bankBalance,
          'accepted_withdrawals': acceptedWithdrawals,
          'rejected_withdrawals': rejectedWithdrawals,
        },
      )
    
    exit(0)

def sendReliably(frame, sequence, peerAddresses):
  # Acknowledgements are keyed by both sender and sequence number.
  senderId = frame[1]
  ackKey = (senderId, sequence)
  peerIds = set(peerAddresses)
  with protocolCondition:
    acknowledgedBySequence[ackKey] = set()

  while True:
    with protocolCondition:
      pendingPeers = peerIds - acknowledgedBySequence[ackKey]
      if not pendingPeers:
        del acknowledgedBySequence[ackKey]
        return

    msgPack = pickle.dumps(frame)
    for peerId in pendingPeers:
      recvSocket.sendto(msgPack, peerAddresses[peerId])

    with protocolCondition:
      protocolCondition.wait(RETRANSMIT_INTERVAL)

def initiatePeer(peerId, nMsgs):
  startRequests.put((peerId, nMsgs))
  return 'Peer process {} started.'.format(peerId)


def main():
  global myself, sentVectorClock, receivedVectorClock
  rpcServer = SimpleXMLRPCServer(
    ('0.0.0.0', PEER_RPC_PORT), allow_none=True, logRequests=False
  )
  rpcServer.register_function(initiatePeer, 'initiate')
  threading.Thread(target=rpcServer.serve_forever, daemon=True).start()
  registerWithGroupManager()

  while True:
    print('Waiting for signal to start...')
    myself, nMsgs = startRequests.get()
    print('I am up, and my ID is: ', str(myself))

    if nMsgs == 0:
      print('Terminating.')
      rpcServer.shutdown()
      break

    # Create receiving message handler
    with protocolCondition:
      readyPeers.clear()
      readyAcks.clear()
      acknowledgedBySequence.clear()
    with vectorClockLock:
      sentVectorClock = [0] * N
      receivedVectorClock = [0] * N
    outgoingComplete.clear()
    recvSocket.settimeout(RETRANSMIT_INTERVAL)
    msgHandler = MsgHandler(recvSocket, nMsgs)
    msgHandler.start()
    print('Handler started')

    PEERS = getListOfPeers()
    peerAddresses = {
      peerId: (address, PEER_UDP_PORT) for peerId, address in enumerate(PEERS)
    }

    # Retry readiness signals until every peer confirms receipt.
    while True:
      with protocolCondition:
        pendingPeers = set(peerAddresses) - readyAcks
        if not pendingPeers:
          break
      for peerId in pendingPeers:
        print('Sending handshake to ', peerAddresses[peerId][0])
        recvSocket.sendto(pickle.dumps(('READY', myself)), peerAddresses[peerId])
      with protocolCondition:
        protocolCondition.wait(RETRANSMIT_INTERVAL)

    print('Main Thread: All peers acknowledged the handshake.')

    # Envia por multicast a operação bancária determinística deste peer.
    for msgNumber in range(0, nMsgs):
      time.sleep(random.randrange(10, 100) / 1000)
      transaction = create_transaction(myself)
      with vectorClockLock:
        sentVectorClock = [
          max(sentVectorClock[index], receivedVectorClock[index])
          for index in range(N)
        ]
        sentVectorClock[myself] += 1
        vectorCopy = list(sentVectorClock)
      sendReliably(
        ('DATA', myself, msgNumber, transaction[0], transaction[1], vectorCopy),
        msgNumber,
        peerAddresses,
      )
      print(
        'Sent {} of {} as message {} to all peers'.format(
          transaction[0], transaction[1], msgNumber
        )
      )

    outgoingComplete.set()


if __name__ == '__main__':
  main()

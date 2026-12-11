from xmlrpc.client import ServerProxy
from xmlrpc.server import SimpleXMLRPCServer
import threading

from constMP import *


logCondition = threading.Condition()
peerLogs = {}


def receivePeerLog(peerId, messages, bankState):
	if peerId < 0 or peerId >= N:
		raise ValueError('Invalid peer ID')
	with logCondition:
		peerLogs[peerId] = {'messages': messages, 'bank_state': bankState}
		logCondition.notify_all()
	return 'Log received from peer {}'.format(peerId)


def startRpcServer():
	rpcServer = SimpleXMLRPCServer(
		('0.0.0.0', COMPARISON_RPC_PORT), allow_none=True, logRequests=False
	)
	rpcServer.register_function(receivePeerLog, 'report_log')
	rpcServer.serve_forever()


def callRpc(address, port, method, *args):
	with ServerProxy('http://{}:{}/'.format(address, port), allow_none=True) as client:
		return getattr(client, method)(*args)


def mainLoop():
	threading.Thread(target=startRpcServer, daemon=True).start()
	while True:
		nMsgs = promptUser()
		peerList = callRpc(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT, 'get_peers')
		print('List of Peers: ', peerList)
		with logCondition:
			peerLogs.clear()
		startPeers(peerList, nMsgs)
		if nMsgs != 0:
			print('Now, wait for the message logs from the communicating peers...')
			waitForLogsAndCompare(nMsgs)
		else:
			print('Stopping.')
			callRpc(GROUPMNGR_ADDR, GROUPMNGR_RPC_PORT, 'stop')
			break


def promptUser():
	return int(input('Enter the number of messages for each peer to send (0 to terminate)=> '))


def startPeers(peerList, nMsgs):
	for peerNumber, peer in enumerate(peerList):
		response = callRpc(peer, PEER_RPC_PORT, 'initiate', peerNumber, nMsgs)
		print(response)


def waitForLogsAndCompare(nMsgs):
	with logCondition:
		while len(peerLogs) < N:
			logCondition.wait()
		peerResults = [peerLogs[peerId] for peerId in range(N)]

	orders = [
		[(message[0], message[1]) for message in result['messages']]
		for result in peerResults
	]
	# Compara as mensagens por posição, os resultados podem divergir mesmo
	# quando todos os peers recebem o mesmo conjunto de mensagens.
	maxLength = max(len(order) for order in orders)
	unordered = 0
	for position in range(maxLength):
		firstMsg = orders[0][position] if position < len(orders[0]) else None
		if any(
			(order[position] if position < len(order) else None) != firstMsg
			for order in orders[1:]
		):
			unordered += 1

	print(
		'Found {} message positions with different delivery order'.format(
			unordered
		)
	)
	for peerId, result in enumerate(peerResults):
		state = result['bank_state']
		print(
			'Peer {} bank balance: {}; accepted withdrawals: {}; '
			'rejected withdrawals: {}'.format(
				peerId,
				state['balance'],
				state['accepted_withdrawals'],
				state['rejected_withdrawals'],
			)
		)

	states = [
		(
			result['bank_state']['balance'],
			result['bank_state']['accepted_withdrawals'],
			result['bank_state']['rejected_withdrawals'],
		)
		for result in peerResults
	]
	print('Replicated bank state converged: {}'.format(len(set(states)) == 1))


if __name__ == '__main__':
	mainLoop()

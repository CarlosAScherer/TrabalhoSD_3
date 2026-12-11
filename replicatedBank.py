from constMP import TRANSACTION_AMOUNT


def create_transaction(sender_id):
    # A regra determinística faz todas as réplicas receberem a mesma operação.
    action = 'DEPOSIT' if sender_id % 2 == 0 else 'WITHDRAW'
    return action, TRANSACTION_AMOUNT


def apply_transaction(balance, transaction):
    action, amount = transaction
    if amount <= 0:
        raise ValueError('Transaction amount must be positive')

    if action == 'DEPOSIT':
        return balance + amount, True
    if action == 'WITHDRAW':
        # A aceitação depende do saldo local e da ordem de entrega.
        if balance < amount:
            return balance, False
        return balance - amount, True

    raise ValueError('Unknown transaction: {}'.format(action))

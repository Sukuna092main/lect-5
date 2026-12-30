import argparse
import json
import os
from pathlib import Path
import socket
import socketserver

HOST = '127.0.0.1'
ROLES = ('coordinator', 'p1', 'p2', 'p3')
FINAL = ('GLOBAL_COMMIT', 'GLOBAL_ABORT')


def rpc(role, base, message, timeout=2):
    with socket.create_connection((HOST, base + ROLES.index(role)), timeout=timeout) as sock:
        sock.sendall((json.dumps(message) + '\n').encode())
        line = sock.makefile('rb').readline(65536)
        if not line:
            raise ConnectionError(f'{role} closed the connection')
        result = json.loads(line)
        if not result.get('ok'):
            raise ValueError(result.get('error', 'Invalid response'))
        return result


class WAL:
    def __init__(self, path):
        self.path = path
        self.states = {}
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open('a+b') as stream:
            stream.seek(0)
            data = stream.read()
            end = data.rfind(b'\n') + 1
            if end < len(data):
                stream.seek(end)
                stream.truncate()
                stream.flush()
                os.fsync(stream.fileno())
            for line in data[:end].splitlines():
                record = json.loads(line)
                self.states[record['tx']] = record['state']

    def append(self, tx, state):
        try:
            with self.path.open('a', encoding='utf-8') as stream:
                stream.write(json.dumps({'tx': tx, 'state': state}) + '\n')
                stream.flush()
                os.fsync(stream.fileno())
        except OSError as error:
            # Never reply with a vote/ACK after a WAL I/O failure.
            print(f'FATAL WAL error: {error}', flush=True)
            os._exit(2)
        self.states[tx] = state
        print(f'[{self.path.stem}] Tx {tx}: WAL {state}', flush=True)


class Node:
    def __init__(self, role, base, logs, abort=False):
        self.role, self.base, self.abort = role, base, abort
        self.wal = WAL(Path(logs) / f'{role}.jsonl')

    def decide(self, tx, decision):
        state = self.wal.states.get(tx)
        if state == decision:
            return {'ok': True, 'ack': self.role}
        if state in FINAL or (decision == 'GLOBAL_COMMIT' and state != 'VOTE_COMMIT'):
            raise ValueError(f'Illegal transition: {state} -> {decision}')
        self.wal.append(tx, decision)
        return {'ok': True, 'ack': self.role}

    def broadcast(self, tx, decision):
        pending = []
        for role in ROLES[1:]:
            try:
                rpc(role, self.base, {'type': decision, 'tx': tx})
                print(f'[coordinator] Tx {tx}: ACK from {role}', flush=True)
            except (OSError, ValueError) as error:
                pending.append(role)
                print(f'[coordinator] Tx {tx}: pending {role}: {error}', flush=True)
        return pending

    def execute(self, tx, crash):
        if tx not in self.wal.states:
            self.wal.append(tx, 'START_2PC')
            votes = []
            for role in ROLES[1:]:
                try:
                    reply = rpc(role, self.base, {'type': 'VOTE_REQUEST', 'tx': tx})
                    votes.append(reply['vote'])
                    print(f'[coordinator] Tx {tx}: {role} -> {reply["vote"]}', flush=True)
                except (OSError, ValueError):
                    votes.append('VOTE_ABORT')
                    print(f'[coordinator] Tx {tx}: {role} unreachable -> ABORT', flush=True)
            if crash == 'before-decision':
                print('[coordinator] CRASH before durable decision', flush=True)
                os._exit(99)
            decision = ('GLOBAL_COMMIT' if all(v == 'VOTE_COMMIT' for v in votes)
                        else 'GLOBAL_ABORT')
            self.wal.append(tx, decision)
            if crash == 'after-decision':
                print('[coordinator] CRASH after durable decision, before broadcast', flush=True)
                os._exit(99)
        decision = self.wal.states[tx]
        pending = self.broadcast(tx, decision)
        return {'ok': True, 'state': decision, 'pending': pending}

    def recover(self):
        for tx, state in list(self.wal.states.items()):
            if self.role == 'coordinator':
                if state == 'START_2PC':
                    self.wal.append(tx, 'GLOBAL_ABORT')
                    state = 'GLOBAL_ABORT'
                self.broadcast(tx, state)
            elif state == 'VOTE_COMMIT':
                try:
                    result = rpc('coordinator', self.base, {'type': 'DECISION', 'tx': tx})
                    decision = result['state']
                except (OSError, ValueError):
                    decision = 'UNKNOWN'
                if decision in FINAL:
                    self.decide(tx, decision)
                else:
                    print(f'[{self.role}] Tx {tx}: READY/BLOCKED; keep waiting', flush=True)

    def handle(self, message):
        kind = message.get('type')
        if kind == 'STATUS':
            return {'ok': True, 'states': self.wal.states.copy()}
        if kind == 'RECOVER':
            self.recover()
            return {'ok': True, 'states': self.wal.states.copy()}
        tx = message.get('tx')
        if not isinstance(tx, str) or not 1 <= len(tx) <= 64:
            raise ValueError('tx must be a nonempty string of at most 64 characters')
        if self.role == 'coordinator':
            if kind == 'DECISION':
                return {'ok': True, 'state': self.wal.states.get(tx, 'UNKNOWN')}
            if kind == 'EXECUTE':
                crash = message.get('crash')
                if crash not in (None, 'before-decision', 'after-decision'):
                    raise ValueError('Invalid crash point')
                return self.execute(tx, crash)
        elif kind == 'VOTE_REQUEST':
            state = self.wal.states.get(tx)
            if state is None:
                locked = 'VOTE_COMMIT' in self.wal.states.values()
                state = 'VOTE_ABORT' if self.abort or locked else 'VOTE_COMMIT'
                self.wal.append(tx, state)
            vote = 'VOTE_COMMIT' if state in ('VOTE_COMMIT', 'GLOBAL_COMMIT') else 'VOTE_ABORT'
            return {'ok': True, 'vote': vote}
        elif kind in FINAL:
            return self.decide(tx, kind)
        raise ValueError('Unknown message type for this role')


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        try:
            message = json.loads(self.rfile.readline(65536))
            if not isinstance(message, dict):
                raise ValueError('Message must be a JSON object')
            result = self.server.node.handle(message)
        except (ValueError, KeyError, TypeError) as error:
            result = {'ok': False, 'error': str(error)}
        except OSError:
            return  # Connection lost before receiving a complete request.
        try:
            self.wfile.write((json.dumps(result) + '\n').encode())
        except OSError:
            pass  # The caller can retry; durable state is already in the WAL.


class Server(socketserver.TCPServer):
    allow_reuse_address = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=ROLES + ('run', 'status', 'recover'))
    parser.add_argument('tx', nargs='?', default='101')
    parser.add_argument('--base', type=int, default=5000)
    parser.add_argument('--logs', default='wal')
    parser.add_argument('--abort', action='store_true')
    parser.add_argument('--crash', choices=('before-decision', 'after-decision'))
    args = parser.parse_args()
    if not 1 <= args.base <= 65532:
        parser.error('--base must be between 1 and 65532')
    if args.mode in ROLES:
        port = args.base + ROLES.index(args.mode)
        with Server((HOST, port), Handler) as server:
            node = Node(args.mode, args.base, args.logs, args.abort)
            server.node = node
            node.recover()
            print(f'[{args.mode}] LISTENING {HOST}:{port}', flush=True)
            server.serve_forever()
    elif args.mode == 'status':
        for role in ROLES:
            try:
                print(role, rpc(role, args.base, {'type': 'STATUS'})['states'])
            except (OSError, ValueError) as error:
                print(role, 'UNAVAILABLE:', error)
    else:
        message = ({'type': 'EXECUTE', 'tx': args.tx, 'crash': args.crash}
                   if args.mode == 'run' else {'type': 'RECOVER'})
        print(rpc('coordinator', args.base, message, timeout=30))


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        pass
    except (OSError, ValueError) as error:
        print(f'ERROR: {error}')
        raise SystemExit(1)

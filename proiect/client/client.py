import socket
import threading
import json
import sys
import time

SERVER_HOST = '127.0.0.1'
SERVER_PORT = 9999


def send_msg(sock, msg: dict):
    data = json.dumps(msg) + "\n"
    sock.sendall(data.encode())


def display_message(msg):
    """Afiseaza mesajele primite de la server."""

    t = msg.get("type", "")

    if t == "welcome":
        print(f"\n{msg.get('message', '')}")

    elif t == "grant":
        print(f"\nACCES PRIMIT: {msg.get('message', '')}")

    elif t == "wait":
        print(f"\nASTEPTARE: {msg.get('message', '')}")

    elif t == "semaphore_state":
        sem = msg.get("semaphore", "")
        owner = msg.get("owner")
        queue = msg.get("queue", [])

        if owner:
            detinator = owner
        else:
            detinator = "nimeni (liber)"

        if queue:
            coada = " -> ".join(queue)
        else:
            coada = "goala"

        print(f"\nStare '{sem}': Detinator={detinator} | Coada={coada}")

    elif t == "list":
        sems = msg.get("semaphores", {})
        if not sems:
            print("\nNu exista semafoare active.")
        else:
            print("\nLista semafoare:")
            for name, info in sems.items():
                owner = info.get("owner")
                queue = info.get("queue", [])

                if owner:
                    detinator = owner
                else:
                    detinator = "liber"

                if queue:
                    coada = " -> ".join(queue)
                else:
                    coada = "goala"

                print(f"  '{name}': Detinator={detinator} | Coada={coada}")

    elif t == "info":
        print(f"\n{msg.get('message', '')}")

    elif t == "error":
        print(f"\nEROARE: {msg.get('message', '')}")

    elif t == "shutdown":
        print(f"\nSERVER INCHIS: {msg.get('message', 'Serverul a fost inchis.')}")

    print(">> ", end="", flush=True)


def recv_loop(sock):
    """Thread separat care asculta mesajele de la server."""

    buffer = ""
    try:
        while True:
            data = sock.recv(4096)
            if not data:
                print("\nServerul a inchis conexiunea.")
                break
            
            buffer += data.decode()
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                    display_message(msg)
                except json.JSONDecodeError:
                    print(f"\nMesaj necunoscut: {line}")
    except Exception as e:
       if "10054" in str(e) or "10053" in str(e):
            print("\nServerul s-a inchis.")
       else:
            print(f"\nEroare receptie: {e}")


def print_help():
    print("""
Comenzi:
  name <NumeTau>     - Seteaza-ti numele
  acquire <semafor>  - Cere acces la semafor
  release <semafor>  - Elibereaza semaforul
  list               - Vezi toate semafoarele
  quit               - Deconecteaza
""")


def main():
    host = SERVER_HOST
    port = SERVER_PORT

    if len(sys.argv) >= 2:
        host = sys.argv[1]
    if len(sys.argv) >= 3:
        port = int(sys.argv[2])

    print(f"Conectare la {host}:{port}...")

    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect((host, port))
    except ConnectionRefusedError:
        print(f"Nu pot conecta la {host}:{port}. Serverul ruleaza?")
        sys.exit(1)

    print(f"Conectat!")
    print_help()

    t = threading.Thread(target=recv_loop, args=(sock,), daemon=True)
    t.start()

    time.sleep(0.3)
    print(">> ", end="", flush=True)

    try:
        while True:
            try:
                line = input().strip()
            except EOFError:
                break

            if not line:
                print(">> ", end="", flush=True)
                continue

            parts = line.split(maxsplit=1)
            cmd = parts[0].lower()

            if len(parts) > 1:
                arg = parts[1].strip()
            else:
                arg = ""

            if cmd in ("quit", "exit"):
                print("Deconectare...")
                break

            elif cmd == "help":
                print_help()
                print(">> ", end="", flush=True)

            elif cmd == "name":
                if not arg:
                    print("Sintaxa: name <NumeTau>")
                    print(">> ", end="", flush=True)
                else:
                    send_msg(sock, {"type": "set_name", "name": arg})

            elif cmd == "acquire":
                if not arg:
                    print("Sintaxa: acquire <nume_semafor>")
                    print(">> ", end="", flush=True)
                else:
                    send_msg(sock, {"type": "acquire", "semaphore": arg})

            elif cmd == "release":
                if not arg:
                    print("Sintaxa: release <nume_semafor>")
                    print(">> ", end="", flush=True)
                else:
                    send_msg(sock, {"type": "release", "semaphore": arg})

            elif cmd == "list":
                send_msg(sock, {"type": "list"})

            else:
                print(f"Comanda '{cmd}' nu exista. Scrie 'help' pentru ajutor.")
                print(">> ", end="", flush=True)

    except KeyboardInterrupt:
        print("\nIntrerupt.")

    finally:
        sock.close()
        print("Conexiune inchisa.")


if __name__ == "__main__":
    main()
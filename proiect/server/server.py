import socket
import threading
import json
import logging
from collections import deque

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(message)s',
    datefmt='%H:%M:%S'
)
log = logging.getLogger(__name__)

HOST = '0.0.0.0'
PORT = 9999

# Dictionar cu semafoare
# Exemplu: { "resursa1": { "owner": "client_1", "queue": deque(["client_2"]) } }
semaphores = {}
semaphores_lock = threading.Lock()

# Dictionar cu clienti conectati
# Exemplu: { "client_1": { "conn": <socket>, "addr": (...), "name": "Alice" } }
clients = {}
clients_lock = threading.Lock()

client_counter = 0
client_counter_lock = threading.Lock()


def generate_client_id():
    global client_counter
    with client_counter_lock:
        client_counter += 1
        return f"client_{client_counter}"


def send_msg(conn, msg: dict):
    try:
        data = json.dumps(msg) + "\n"
        conn.sendall(data.encode())
    except Exception as e:
        log.warning(f"Eroare trimitere mesaj: {e}")


def broadcast_semaphore_state(sem_name):
    """Trimite starea semaforului catre toti clientii."""

    with semaphores_lock:
        if sem_name not in semaphores:
            return
        sem = semaphores[sem_name]
        owner_id = sem["owner"]
        queue_list = list(sem["queue"])

    with clients_lock:
        if owner_id and owner_id in clients:
            owner_name = clients[owner_id]["name"]
        else:
            owner_name = None

        queue_names = []
        for cid in queue_list:
            if cid in clients:
                queue_names.append(clients[cid]["name"])

        all_clients = list(clients.values())

    state_msg = {
        "type": "semaphore_state",
        "semaphore": sem_name,
        "owner": owner_name,
        "queue": queue_names
    }

    for c in all_clients:
        send_msg(c["conn"], state_msg)


def handle_acquire(client_id, sem_name):
    """Proceseaza cererea unui client de a obtine un semafor."""

    with semaphores_lock:
        if sem_name not in semaphores:
            semaphores[sem_name] = {"owner": None, "queue": deque()}

        sem = semaphores[sem_name]

        if sem["owner"] is None:
            sem["owner"] = client_id
            granted = True
            already_owner = False
        elif sem["owner"] == client_id:
            granted = True
            already_owner = True
        else:
            if client_id not in sem["queue"]:
                sem["queue"].append(client_id)
            granted = False
            already_owner = False

    with clients_lock:
        conn = clients[client_id]["conn"]
        client_name = clients[client_id]["name"]

    if granted:
        if already_owner:
            log.info(f"{client_name} deja detine semaforul '{sem_name}'")
            send_msg(conn, {
                "type": "info",
                "semaphore": sem_name,
                "message": f"Deja detii semaforul '{sem_name}'."
            })
        else:
            log.info(f"{client_name} a primit semaforul '{sem_name}'")
            send_msg(conn, {
                "type": "grant",
                "semaphore": sem_name,
                "message": f"Ai primit accesul la '{sem_name}'"
            })
    else:
        with semaphores_lock:
            coada = list(semaphores[sem_name]["queue"])
            if client_id in coada:
                pozitie = coada.index(client_id) + 1
            else:
                pozitie = "?"

        log.info(f"{client_name} asteapta semaforul '{sem_name}' (pozitia {pozitie})")
        send_msg(conn, {
            "type": "wait",
            "semaphore": sem_name,
            "message": f"Semaforul '{sem_name}' e ocupat. Esti pe pozitia {pozitie} in coada."
        })

    broadcast_semaphore_state(sem_name)


def release_semaphore(client_id, sem_name, reason="release"):
    """Elibereaza semaforul si il da urmatorului din coada."""

    next_client_id = None

    with semaphores_lock:
        if sem_name not in semaphores:
            return False

        sem = semaphores[sem_name]

        if sem["owner"] != client_id:
            return False

        if sem["queue"]:
            next_client_id = sem["queue"].popleft()
            sem["owner"] = next_client_id
        else:
            sem["owner"] = None

    with clients_lock:
        if client_id in clients:
            client_name = clients[client_id]["name"]
        else:
            client_name = client_id

    if reason == "disconnect":
        log.info(f"{client_name} s-a deconectat, semaforul '{sem_name}' eliberat automat")
    else:
        log.info(f"{client_name} a eliberat semaforul '{sem_name}'")

    if next_client_id is not None:
        with clients_lock:
            if next_client_id in clients:
                next_conn = clients[next_client_id]["conn"]
                next_name = clients[next_client_id]["name"]
            else:
                next_conn = None
                next_name = next_client_id

        log.info(f"{next_name} a primit semaforul '{sem_name}' (era in coada)")

        if next_conn is not None:
            send_msg(next_conn, {
                "type": "grant",
                "semaphore": sem_name,
                "message": f"Ai primit accesul la '{sem_name}' (erai in coada)"
            })

    broadcast_semaphore_state(sem_name)
    return True


def handle_client(conn, addr, client_id):
    """Ruleaza intr-un thread separat pentru fiecare client conectat."""

    with clients_lock:
        client_name = clients[client_id]["name"]

    log.info(f"{client_name} s-a conectat de la {addr}")
    send_msg(conn, {
        "type": "welcome",
        "client_id": client_id,
        "message": f"Conectat la server! ID-ul tau: {client_id}"
    })

    buffer = ""

    try:
        while True:
            data = conn.recv(4096)

            if not data:
                break

            buffer += data.decode()

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()

                if not line:
                    continue

                try:
                    msg = json.loads(line)
                    handle_message(client_id, msg)
                except json.JSONDecodeError:
                    send_msg(conn, {
                        "type": "error",
                        "message": "Mesaj invalid."
                    })

    except Exception as e:
        log.warning(f"Eroare la clientul {client_name}: {e}")

    finally:
        handle_disconnect(client_id)
        conn.close()


def handle_message(client_id, msg):
    """Primeste un mesaj si il redirectioneaza catre functia potrivita."""

    with clients_lock:
        if client_id not in clients:
            return
        conn = clients[client_id]["conn"]

    msg_type = msg.get("type", "")

    if msg_type == "set_name":
        new_name = msg.get("name", "").strip()
        if new_name:
            with clients_lock:
                clients[client_id]["name"] = new_name
            log.info(f"{client_id} si-a setat numele: '{new_name}'")
            send_msg(conn, {
                "type": "info",
                "message": f"Numele tau este acum '{new_name}'"
            })

    elif msg_type == "acquire":
        sem_name = msg.get("semaphore", "").strip()
        if not sem_name:
            send_msg(conn, {
                "type": "error",
                "message": "Trebuie sa specifici numele semaforului."
            })
        else:
            handle_acquire(client_id, sem_name)

    elif msg_type == "release":
        sem_name = msg.get("semaphore", "").strip()
        if not sem_name:
            send_msg(conn, {
                "type": "error",
                "message": "Trebuie sa specifici numele semaforului."
            })
        else:
            ok = release_semaphore(client_id, sem_name, reason="release")
            if not ok:
                send_msg(conn, {
                    "type": "error",
                    "message": f"Nu detii semaforul '{sem_name}'."
                })
            else:
                send_msg(conn, {
                    "type": "info",
                    "message": f"Semaforul '{sem_name}' a fost eliberat."
                })

    elif msg_type == "list":
        with semaphores_lock:
            result = {}
            for name, sem in semaphores.items():
                with clients_lock:
                    if sem["owner"] and sem["owner"] in clients:
                        owner_name = clients[sem["owner"]]["name"]
                    else:
                        owner_name = None

                    queue_names = []
                    for cid in sem["queue"]:
                        if cid in clients:
                            queue_names.append(clients[cid]["name"])

                result[name] = {"owner": owner_name, "queue": queue_names}

        send_msg(conn, {"type": "list", "semaphores": result})

    else:
        send_msg(conn, {
            "type": "error",
            "message": f"Comanda '{msg_type}' nu exista. Incearca: acquire, release, list."
        })


def handle_disconnect(client_id):
    """Apelata automat cand un client se deconecteaza."""

    with clients_lock:
        if client_id not in clients:
            return
        client_name = clients[client_id]["name"]

    log.info(f"{client_name} s-a deconectat")

    with semaphores_lock:
        owned_sems = []
        for name, sem in semaphores.items():
            if sem["owner"] == client_id:
                owned_sems.append(name)

        for sem in semaphores.values():
            if client_id in sem["queue"]:
                sem["queue"].remove(client_id)

    for sem_name in owned_sems:
        release_semaphore(client_id, sem_name, reason="disconnect")

    with clients_lock:
        clients.pop(client_id, None)


def start_server():
    """Porneste serverul si accepta conexiuni."""

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((HOST, PORT))
    server_sock.listen(50)

    log.info(f"Serverul a pornit pe portul {PORT}")

    while True:
        try:
            conn, addr = server_sock.accept()
            client_id = generate_client_id()

            with clients_lock:
                clients[client_id] = {
                    "conn": conn,
                    "addr": addr,
                    "name": client_id
                }

            t = threading.Thread(
                target=handle_client,
                args=(conn, addr, client_id),
                daemon=True
            )
            t.start()

        except Exception as e:
            log.error(f"Eroare la acceptarea conexiunii: {e}")


if __name__ == "__main__":
    start_server()
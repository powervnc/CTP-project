import sys
import socket

if __name__ == "__main__":
    msg = "P\n30,?,910,t,Arte Plastice,46.77905,23.61831,29,27,1793707503.0917642\n36B,P-ța M. Viteazul Vest,919,t,Frumoasa,46.78832,23.65384,21,155,1793707503.0917642" if len(sys.argv) < 2 else sys.argv[1]
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as c_sock:
        print("Connecting to server")
        c_sock.connect((socket.gethostname(), 8080))
        print(f"Connected to server\nNow sending message: {msg}")
        c_sock.send(msg.encode())
        msg = c_sock.recv(256).decode()
        print(f"Received message: {msg}")

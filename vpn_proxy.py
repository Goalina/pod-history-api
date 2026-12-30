#!/usr/bin/env python3
"""TCP 代理：监听 5443 -> TARGET_HOST:TARGET_PORT（sz-lab apiserver）。

运行在 sz-lab VPN 代理 Pod 内，与 OpenVPN sidecar 共享网络命名空间，
因此到 10.0.254.194:6443 的流量经 tun0 转发。api-server/collector 只连本
代理 Service，VPN 故障只影响 sz-lab 一个目标，不影响其他组件 Pod readiness。
"""
import logging
import os
import socket
import threading

LISTEN_HOST = os.environ.get("LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "5443"))
TARGET_HOST = os.environ.get("TARGET_HOST", "10.0.254.194")
TARGET_PORT = int(os.environ.get("TARGET_PORT", "6443"))
CONNECT_TIMEOUT = float(os.environ.get("CONNECT_TIMEOUT", "10"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [vpn-proxy] %(message)s")
log = logging.getLogger("vpn_proxy")


def _pipe(src, dst):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except Exception:
        pass
    finally:
        for s in (src, dst):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                s.close()
            except Exception:
                pass


def _handle(client):
    try:
        upstream = socket.create_connection((TARGET_HOST, TARGET_PORT), timeout=CONNECT_TIMEOUT)
    except Exception as e:
        log.warning("connect %s:%s failed: %s", TARGET_HOST, TARGET_PORT, e)
        try:
            client.close()
        except Exception:
            pass
        return
    upstream.settimeout(None)
    client.settimeout(None)
    t1 = threading.Thread(target=_pipe, args=(client, upstream), daemon=True)
    t2 = threading.Thread(target=_pipe, args=(upstream, client), daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((LISTEN_HOST, LISTEN_PORT))
    srv.listen(128)
    log.info("listening %s:%s -> %s:%s", LISTEN_HOST, LISTEN_PORT, TARGET_HOST, TARGET_PORT)
    while True:
        client, _ = srv.accept()
        threading.Thread(target=_handle, args=(client,), daemon=True).start()


if __name__ == "__main__":
    main()

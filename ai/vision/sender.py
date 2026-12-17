"""Adaptador TCP de visión: trama v0.1 (4 bytes big-endian + UTF-8 estricto) y envío de eventos v0.2.

Reutiliza nodes/python/transport.py: lectura exacta de cabecera y cuerpo, validación de tamaño
(1..65536), UTF-8 estricto y errores explícitos (nunca devuelve una respuesta vacía en silencio).
"""
from nodes.python import transport as _t
from nodes.python.client import UnknownOutcome, V2Client

MAX_FRAME = _t.MAX_FRAME
TransportError = _t.TransportError


def send_message(host: str, port: int, message: str, timeout: float = 5.0) -> str:
    """Envía un mensaje v0.1 (p. ej. 'PING' o 'ECHO ...') y devuelve la respuesta completa.

    Lanza TransportError (TIMEOUT, CLOSED, CONNECT, IO o FRAME) en lugar de devolver ''.
    Un solo intento: el llamador decide si reintentar.
    """
    with _t.TcpClient(host, port, connect_timeout=timeout, read_timeout=timeout, attempts=1) as c:
        return c.request(message)


def submit_event(target: str, event, sender_id: str = "vision", timeout: float = 5.0):
    """Envía un evento canónico v0.2 (SUBMIT_EVENT). Devuelve el Envelope de respuesta.

    Hoy un nodo standalone responde ERROR NOT_IMPLEMENTED: no hay consenso ni almacenamiento.
    Un fallo tras enviar se informa como UnknownOutcome (no se reintenta automáticamente).
    """
    with V2Client.connect(target, sender_id, connect_timeout=timeout, read_timeout=timeout, attempts=1) as c:
        return c.submit_event(event)


__all__ = ["send_message", "submit_event", "TransportError", "UnknownOutcome", "MAX_FRAME"]

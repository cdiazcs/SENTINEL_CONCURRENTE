import json
import math
from pathlib import Path
from urllib.parse import urlsplit
from nodes.python.protocol_v02 import is_id

KINDS = {'synthetic', 'rtsp', 'mjpeg', 'usb', 'video'}


def load_cameras(path):
    config = json.loads(Path(path).read_text(encoding='utf-8'))
    if set(config) != {'version', 'cameras'} or config['version'] != 1:
        raise ValueError('configuración de cámaras incompatible')
    cameras = config['cameras']
    if not isinstance(cameras, list) or not 1 <= len(cameras) <= 8:
        raise ValueError('se requieren entre una y ocho cámaras')
    seen, result = set(), []
    for raw in cameras:
        allowed = {'id', 'name', 'source', 'kind', 'fps', 'width', 'height', 'timeout_s', 'reconnect_s', 'enabled'}
        if set(raw) != allowed:
            raise ValueError('campos de cámara incompatibles')
        item = dict(raw)
        if not is_id(item['id']) or item['id'] in seen or not isinstance(item['name'], str) or len(item['name']) > 80:
            raise ValueError('identificador duplicado o nombre inválido')
        seen.add(item['id'])
        if item['kind'] not in KINDS or type(item['enabled']) is not bool:
            raise ValueError('tipo de fuente inválido')
        for key, lower, upper in [('fps', .1, 60), ('timeout_s', .1, 30), ('reconnect_s', .1, 60)]:
            if type(item[key]) not in (int, float) or not math.isfinite(item[key]) or not lower <= item[key] <= upper:
                raise ValueError('parámetro de captura fuera de rango: ' + key)
        if any(type(item[key]) is not int or not 16 <= item[key] <= 4096 for key in ('width', 'height')):
            raise ValueError('dimensiones inválidas')
        source = item['source']
        if item['kind'] in ('rtsp', 'mjpeg'):
            parsed = urlsplit(source)
            expected = ('rtsp',) if item['kind'] == 'rtsp' else ('http', 'https')
            if parsed.scheme not in expected or not parsed.hostname or parsed.username or parsed.password:
                raise ValueError('URL inválida; configurar credenciales fuera del archivo versionado')
        elif item['kind'] == 'usb':
            if type(source) is not int or not 0 <= source <= 16:
                raise ValueError('índice USB inválido')
        elif item['kind'] == 'synthetic':
            if type(source) is not int or not 0 <= source <= 1000000 or (item['width'], item['height']) != (32, 32):
                raise ValueError('la fuente sintética usa semilla entera y 32x32')
        elif not isinstance(source, str) or not Path(source).is_file():
            raise ValueError('archivo de video ausente')
        result.append(item)
    return result


def public_camera(item):
    return {key: value for key, value in item.items() if key != 'source'}

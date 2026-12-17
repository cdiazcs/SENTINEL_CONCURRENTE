# SENTINEL-D | Base inicial v0.1

**Examen Final CC4P1 — Programación Concurrente y Distribuida**  
Universidad Nacional de Ingeniería — 2026-II  
Equipo de 3 integrantes

## 1. Descripción del proyecto

SENTINEL-D es un sistema distribuido de reconocimiento facial multicámara que permitirá realizar entrenamiento de modelos de inteligencia artificial de manera secuencial y paralela distribuida, utilizando algoritmos de consenso para garantizar la consistencia de los registros y la tolerancia a fallos.

El proyecto utilizará tres lenguajes de programación:

- **Python:** inteligencia artificial y consenso Hashgraph.
- **Java:** comunicación distribuida, Raft y Multi-Paxos.
- **Go:** consenso PBFT, clientes y evaluación de rendimiento.

La versión inicial v0.1 implementa únicamente la comunicación TCP concurrente entre los tres lenguajes. Los demás módulos deberán ser desarrollados progresivamente por cada integrante.

## 2. Distribución de responsabilidades

### Integrante 1 — Python: Inteligencia artificial y Hashgraph

**Objetivo:** desarrollar el módulo de inteligencia artificial, procesamiento multicámara y algoritmo de consenso basado en DAG.

**Responsabilidades:**

- Implementar el registro de participantes voluntarios y autorizados.
- Preparar y organizar el dataset de entrenamiento.
- Desarrollar el entrenamiento secuencial del modelo.
- Desarrollar el entrenamiento paralelo distribuido mediante workers.
- Guardar, cargar y versionar los modelos entrenados.
- Permitir la incorporación de nuevos participantes.
- Implementar el procesamiento concurrente de al menos tres cámaras IP.
- Generar eventos de reconocimiento con fotografía, identificador, fecha, hora y cámara.
- Implementar el algoritmo de consenso Hashgraph.
- Integrar los eventos de reconocimiento con el módulo de consenso mediante sockets TCP.
- Realizar pruebas de funcionamiento y rendimiento del entrenamiento.

**Carpetas de trabajo:**

- `nodes/python/`
- `ai/training/`
- `ai/vision/`
- `consensus/hashgraph/`

**Ramas asignadas:**

- `feature/python-training`
- `feature/python-vision`
- `feature/hashgraph`

**Entregables:**

- Modelo entrenado y versionado.
- Entrenamiento secuencial y paralelo distribuido.
- Reconocimiento multicámara funcional en entorno controlado.
- Implementación y pruebas de Hashgraph.
- Métricas de entrenamiento y reconocimiento.
- Documentación técnica de sus módulos.

### Integrante 2 — Cristian: Java, arquitectura y consenso

**Objetivo:** desarrollar la arquitectura de comunicación distribuida, los algoritmos de consenso clásicos y la persistencia consistente de registros.

**Responsabilidades:**

- Definir y mantener el protocolo TCP común.
- Implementar la comunicación entre Python, Java y Go.
- Gestionar conexiones concurrentes mediante hilos.
- Implementar el algoritmo de consenso Raft.
- Implementar el algoritmo de consenso Multi-Paxos.
- Implementar la replicación de registros.
- Garantizar la persistencia de registros confirmados.
- Implementar mecanismos para recuperar nodos después de una falla.
- Gestionar identificadores únicos y evitar registros duplicados.
- Proteger los recursos compartidos contra condiciones de carrera.
- Realizar pruebas de consistencia entre nodos.
- Coordinar la integración general del proyecto.
- Elaborar los diagramas de arquitectura y comunicación.

**Carpetas de trabajo:**

- `common/`
- `nodes/java/`
- `consensus/raft/`
- `consensus/multipaxos/`
- `storage/`
- `tests/`

**Ramas asignadas:**

- `feature/java-transport`
- `feature/raft`
- `feature/multipaxos`

**Entregables:**

- Protocolo TCP documentado.
- Comunicación funcional entre los tres lenguajes.
- Implementación de Raft y Multi-Paxos.
- Replicación y persistencia de registros.
- Pruebas de tolerancia a fallos.
- Diagramas de arquitectura y protocolos.
- Documentación técnica de sus módulos.

### Integrante 3 — Go: PBFT, clientes y benchmarks

**Objetivo:** desarrollar el algoritmo de consenso bizantino, el cliente vigilante y las herramientas de evaluación experimental.

**Responsabilidades:**

- Implementar el nodo distribuido en Go.
- Gestionar conexiones concurrentes mediante goroutines.
- Implementar el algoritmo de consenso PBFT.
- Implementar sus fases Pre-Prepare, Prepare y Commit.
- Desarrollar pruebas ante fallos bizantinos controlados.
- Desarrollar el cliente vigilante web y móvil.
- Visualizar registros confirmados, fotografías, fechas, horas y cámaras.
- Visualizar el estado de los nodos y el algoritmo seleccionado.
- Desarrollar un generador de transacciones concurrentes.
- Evaluar los algoritmos con cargas de 1 000, 10 000, 100 000 y 1 000 000 de transacciones, respetando el límite de diez minutos por prueba.
- Medir latencia, throughput y tiempo de recuperación.
- Generar tablas y gráficas comparativas con resultados reales.
- Apoyar las pruebas de escalabilidad.

**Carpetas de trabajo:**

- `nodes/go/`
- `consensus/pbft/`
- `client/`
- `benchmark/`

**Ramas asignadas:**

- `feature/go-pbft`
- `feature/dashboard`
- `feature/benchmark`

**Entregables:**

- Implementación y pruebas de PBFT.
- Cliente vigilante web y móvil.
- Generador de carga concurrente.
- Resultados experimentales de los algoritmos.
- Gráficas comparativas.
- Documentación técnica de sus módulos.

## 3. Configuración del entorno

Los tres integrantes trabajaremos inicialmente en Windows.

Todos deberán instalar:

- Git.
- Visual Studio Code (opcional).
- Python 3.12 (obligatorio para `ai/training` y `ai/vision`; ver la sección 12).
- Java JDK 21.
- Go 1.23 o superior.
- VirtualBox y Ubuntu 24.04 LTS para las pruebas posteriores en Linux.

Verificar las instalaciones desde PowerShell:

```powershell
git --version
python --version
javac -version
go version
```

No es necesario formatear Windows ni instalar Linux como sistema operativo principal.

Para cumplir con el requisito de utilizar dos sistemas operativos, posteriormente ejecutaremos los nodos en Windows y Ubuntu mediante máquinas virtuales.

El proyecto debe funcionar localmente, sin Internet y sin depender de Docker.

## 4. Organización de ramas Git

| Rama | Responsable |
|---|---|
| `main` | Versión estable del proyecto |
| `dev` | Integración de los tres integrantes |
| `feature/python-training` | Integrante 1 |
| `feature/python-vision` | Integrante 1 |
| `feature/hashgraph` | Integrante 1 |
| `feature/java-transport` | Integrante 2 |
| `feature/raft` | Integrante 2 |
| `feature/multipaxos` | Integrante 2 |
| `feature/go-pbft` | Integrante 3 |
| `feature/dashboard` | Integrante 3 |
| `feature/benchmark` | Integrante 3 |
| `feature/integration` | Todo el equipo |
| `docs/final` | Todo el equipo |

Cada integrante deberá trabajar únicamente en las ramas correspondientes a sus funcionalidades.

Todos los cambios deberán integrarse mediante Pull Requests hacia `dev`. La rama `main` estará reservada para versiones estables.

## 5. Primeros pasos de cada integrante

Clonar el repositorio:

```powershell
git clone URL_DEL_REPOSITORIO
cd SENTINEL-D
git switch dev
git pull origin dev
```

**Integrante 1:**

```powershell
git switch -c feature/python-training
git push -u origin feature/python-training
```

**Integrante 2:**

```powershell
git switch -c feature/java-transport
git push -u origin feature/java-transport
```

**Integrante 3:**

```powershell
git switch -c feature/go-pbft
git push -u origin feature/go-pbft
```

Si la rama ya existe en GitHub, deberán utilizar `git switch nombre-de-la-rama` en lugar de crearla nuevamente.

## 6. Ejecución de la versión inicial

Antes de implementar nuevas funcionalidades, los tres integrantes deberán comprobar que la base inicial funciona correctamente.

**Terminal 1 — Python:**

```powershell
python nodes/python/node.py --host 127.0.0.1 --port 9101
```

**Terminal 2 — Java:**

El nodo Java está modularizado en `nodes/java/src/`, por lo que se compila con el script del módulo (`javac --release 21`, sin dependencias externas):

```powershell
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1
java -cp build/java Node 127.0.0.1 9102
```

En Ubuntu:

```bash
sh nodes/java/build.sh
java -cp build/java Node 127.0.0.1 9102
```

Detalles del transporte Java, opciones y pruebas: `docs/cristian/FASE-I-TRANSPORTE.md`.

**Terminal 3 — Go:**

```powershell
go run nodes/go/main.go -host 127.0.0.1 -port 9103
```

**Terminal 4 — Pruebas:**

```powershell
python tests/smoke.py
```

El resultado esperado es que los tres nodos respondan correctamente.

Actualmente los nodos reciben conexiones concurrentes y responden mensajes PING y ECHO. Todavía no son réplicas de consenso.

## 7. Primera prueba distribuida entre laptops

Los tres integrantes deberán conectarse a la misma red local.

Cada integrante ejecutará su nodo correspondiente.

**Laptop 1 — Integrante Python:**

```powershell
python nodes/python/node.py --host 0.0.0.0 --port 9101
```

**Laptop 2 — Integrante Java:**

```powershell
powershell -ExecutionPolicy Bypass -File nodes/java/build.ps1
java -cp build/java Node 0.0.0.0 9102
```

En Ubuntu:

```bash
sh nodes/java/build.sh
java -cp build/java Node 0.0.0.0 9102
```

**Laptop 3 — Integrante Go:**

```powershell
go run nodes/go/main.go -host 0.0.0.0 -port 9103
```

Cada integrante deberá obtener su dirección IPv4 utilizando:

```powershell
ipconfig
```

Desde cualquiera de las laptops, ejecutar:

```powershell
python tests/smoke.py --targets 192.168.1.10:9101 192.168.1.11:9102 192.168.1.12:9103
```

Reemplazar las direcciones IP de ejemplo por las direcciones reales de los equipos.

Permitir únicamente los puertos necesarios en el firewall de Windows para redes privadas. No desactivar el firewall ni exponer los servicios a Internet.

Guardar evidencias de las pruebas para el informe final.

## 8. Plan de desarrollo por fases

| Fase | Integrante 1 | Integrante 2 | Integrante 3 |
|---|---|---|---|
| I. Configuración | Nodo Python | Nodo Java y protocolo | Nodo Go |
| II. Desarrollo inicial | Dataset y entrenamiento secuencial | Transporte y Raft | PBFT |
| III. Desarrollo avanzado | Entrenamiento distribuido | Multi-Paxos | Cliente vigilante |
| IV. Consenso | Hashgraph | Persistencia y recuperación | Generador de carga |
| V. Integración | Procesamiento multicámara | Integración de algoritmos | Integración del dashboard |
| VI. Pruebas | Rendimiento de IA | Consistencia y fallos | Benchmarks |
| VII. Despliegue | Python en Windows y Linux | Java en Windows y Linux | Go en Windows y Linux |
| VIII. Entrega | Documentación de IA | Arquitectura y consenso | Resultados y gráficas |

Cada fase deberá finalizar con código funcional, pruebas y un Pull Request hacia `dev`.

## 9. Reglas obligatorias de desarrollo

- Utilizar sockets TCP nativos.
- No utilizar WebSocket, Socket.IO, RabbitMQ, gRPC ni frameworks de comunicación.
- Utilizar mecanismos de concurrencia propios de cada lenguaje.
- Proteger los recursos compartidos para evitar corrupción de registros.
- Mantener compatibilidad con Windows y Linux.
- No modificar el protocolo común sin coordinación previa.
- Realizar commits pequeños y descriptivos.
- No realizar merge de código que no haya sido probado.
- No subir fotografías personales, contraseñas, pesos de modelos ni archivos innecesarios a GitHub.
- Utilizar datos autorizados y realizar las pruebas en un entorno controlado.
- No presentar resultados simulados como resultados experimentales reales.

## 10. Documentación y entrega final

Cada integrante será responsable de documentar su código, arquitectura, algoritmos, pruebas y resultados.

La entrega final deberá incluir:

- Código fuente en Python, Java y Go.
- Informe académico en PDF.
- Presentación en PDF.
- Diagrama de arquitectura.
- Diagramas de protocolos.
- Evidencias del funcionamiento distribuido.
- Resultados experimentales.
- Comparación de algoritmos de consenso.
- Video vertical de aproximadamente un minuto.

Consultar con el profesor el formato de entrega de los pesos entrenados y las dependencias especializadas de IA.

## 11. Objetivos del equipo

Para aspirar a una calificación de 20/20, nos planteamos las siguientes metas:

- Tres lenguajes de programación interoperables.
- Dos sistemas operativos.
- Mínimo tres cámaras IP.
- Entrenamiento con 30 o más participantes voluntarios, según disponibilidad.
- Entrenamiento secuencial y paralelo distribuido.
- Cuatro algoritmos de consenso: Raft, Multi-Paxos, PBFT y Hashgraph.
- Persistencia de modelos, registros e imágenes.
- Tolerancia a fallos demostrada en vivo.
- Cliente vigilante web y móvil.
- Evaluación experimental con cargas crecientes.
- Funcionamiento completamente local mediante LAN y Wi-Fi.

La cantidad de participantes y las pruebas adicionales son metas propuestas por el equipo. Se priorizará el cumplimiento de los requisitos obligatorios del examen.

## 12. Estado del proyecto

Revisado el 17 de diciembre de 2026 sobre la rama `dev`. El detalle por requisito está en `docs/RUBRICA.md` y el estado de cada bloque de la arquitectura en `docs/ARQUITECTURA.md`.

Hoy existen el transporte TCP en los tres lenguajes, el nodo Java modularizado con un borrador del protocolo v0.2, el entrenamiento secuencial y paralelo local en Python, el procesamiento concurrente de tres cámaras (probado con cámaras simuladas), un Hashgraph parcial y un modelo de PBFT dentro de un solo proceso. Todavía no existen Raft, Multi-Paxos, la persistencia replicada, el envío de eventos de las cámaras al consenso, el cliente vigilante ni el benchmark. El nodo Go solo responde PING y ECHO. El entrenamiento paralelo usa varios procesos de una misma máquina, no workers en máquinas distintas. En Hashgraph, el orden causal es correcto en cada nodo, pero el orden total aún no coincide entre nodos.

### Versión de Python

Los módulos `ai/training` y `ai/vision` requieren Python 3.12. El motivo es que NumPy 2.2.6 no carga en Python 3.14 en Windows (falla al importar sus extensiones nativas), mientras que las versiones fijadas en `requirements.txt` (numpy 1.26.4 y opencv-python 4.10.0.84) tienen paquetes compilados para Python 3.12 en Windows y en Linux. Para preparar el entorno sin tocar el Python del sistema:

```powershell
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
```

En Ubuntu: `python3.12 -m venv .venv` y `.venv/bin/python -m pip install -r requirements.txt`. Los nodos de `nodes/python`, `tests/smoke.py` y `consensus/hashgraph` solo usan la biblioteca estándar y funcionan también con versiones más nuevas.

### Decisiones abiertas

Ninguna de estas decisiones está tomada; cada una queda pendiente de confirmar con el profesor:

1. ¿Son 3 o 4 algoritmos de consenso? Raft cuenta como algoritmo tolerante a caídas (CFT), por lo que Multi-Paxos no sería obligatorio. Pendiente de confirmar con el profesor.
2. ¿Una web adaptable a pantallas pequeñas (responsive) cuenta como cliente móvil? Pendiente de confirmar con el profesor.
3. ¿Se puede usar un celular como cámara IP? Pendiente de confirmar con el profesor.
4. ¿Cómo se entregan los pesos del modelo si la entrega es un ZIP de código fuente? Pendiente de confirmar con el profesor.


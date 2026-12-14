# Matriz de cumplimiento — Final CC4P1 2026-II
Fuente: Final262_cc4P1-v07, páginas 1–6. No presenta puntuación detallada. Estado inicial: pendiente salvo transporte local básico.

| Requisito | Evidencia prevista | Responsable |
|---|---|---|
| Modelo entrenado, pesos persistentes y accesibles | registro de versiones y prueba de recarga | I1 |
| Entrenamiento secuencial y distribuido | tiempos y workers en máquinas distintas | I1 |
| Incorporar nuevas personas y evaluar n | prueba autorizada, conteo y métricas | I1 |
| Mínimo tres cámaras IP y procesamiento simultáneo | demo física y FPS | I1 |
| Foto, fecha, hora, cámara y registro continuo | cliente desktop/web y móvil | I1/I3 |
| Raft explícito p.2 | caída y recuperación | I2 |
| CFT + BFT + DAG p.1 | Multi-Paxos, PBFT, Hashgraph | I2/I3/I1 |
| Consumo del modelo y eventos con consenso | integración de versiones y registros confirmados | Todos |
| Tres lenguajes, tercero en otro nodo | Python, Java, Go | Todos |
| Dos SO y lenguajes en ambos | matriz Windows/Ubuntu | Todos |
| Solo sockets nativos, hilos, sin frameworks de comunicación | revisión de código | Todos |
| LAN y Wi-Fi, sin Internet, sin contenedor obligatorio | ensayo offline | Todos |
| Iniciar servidores/workers antes de clientes | script y demo | Todos |
| Ingreso individual de registros y monitor de workers | demo cliente | I3 |
| 1k, 10k, 100k, 1M transacciones (ejemplos); detener si >10 min | CSV y gráficas | I3 |
| Continuidad ante fallo | pruebas por protocolo | Todos |
| Arquitectura y diagramas de protocolo | docs | Todos |
| Informe PDF, presentación PDF, código fuente, video vertical ~1 min | entrega Univirtual | Todos |

Ambigüedades a confirmar: Raft adicional a tres algoritmos (plan conservador: cuatro); aceptación de librerías IA/captura IP y cómo se aplica restricción sockets a cliente web/cámara; aceptación de celular como cámara IP; cómo entregar pesos necesarios si solo se solicitan fuentes en ZIP. No asumir que una VM equivale a equipo físico independiente para pruebas de fallo físico.

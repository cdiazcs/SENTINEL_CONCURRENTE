# Roles y criterios de aceptación
## I1 — Python
- Training: modo secuencial y distribuido, mismos datos y modelo, agregación real de parámetros/gradientes, versiones persistentes, incorporación autorizada de nuevos participantes. Medir tiempos y calidad.
- Vision: adquisición de tres cámaras IP, procesamiento concurrente, eventos de prueba y evidencia autorizada; no publicar biometría en repositorio.
- DAG: estudiar Hashgraph, eventos con padres, gossip y votación virtual; pruebas de orden y fallos. Si alcance no viable, acordar alternativa con profesor, no simular consenso como si fuera real.
## I2 — Java
- Contrato TCP, clientes y servidor interoperables; IDs, framing, timeouts, reintentos.
- Raft: elección, AppendEntries, commit correcto, persistencia y recuperación. Multi-Paxos: ballots, prepare/accept, mayoría, recuperación del líder y slots. Pruebas de seguridad y progreso bajo supuestos explícitos.
- Persistencia de eventos y sincronización; coordinar integración de evidencias y modelos.
## I3 — Go
- PBFT: pre-prepare, prepare, commit, autenticación, view change y pruebas de fallos con 4 nodos.
- Cliente vigilante escritorio/web y móvil, lectura de eventos confirmados, monitor de workers.
- Benchmark reproducible y gráficos. Go debe ser nodo real, no solo script.
## Todos
Primero validar sus nodos en Windows, después en Ubuntu. Revisiones cruzadas. I1 tiene carga alta: I3 apoya DAG o I2 apoya integración IA según avance. Cada uno documenta su protocolo y pruebas. Ningún algoritmo se considera listo solo por responder PING.

# Arquitectura objetivo (no implementada aún)
```mermaid
flowchart TD
 T[Coordinador entrenamiento Python] --> W[Workers entrenamiento]
 W --> M[Modelo versionado]
 M --> V[Servidores testeo]
 C[3 cámaras IP] --> V
 V --> Q[Adaptador consenso TCP]
 Q --> R[Modo Raft o Multi-Paxos o PBFT o Hashgraph]
 R --> S[Estado replicado y persistencia]
 S --> D[Cliente vigilante web o escritorio y móvil]
```
Una configuración experimental por algoritmo, no cuatro algoritmos votando simultáneamente. Mismo contrato de aplicación, cargas y criterios de medición. Modelo y evidencias deben sobrevivir fallos según diseño documentado; un hash por sí solo no replica datos.

## Fase inicial
Los tres nodos de transporte independientes escuchan en 9101/9102/9103. El cliente de pruebas verifica framing y concurrencia. No hay comunicación nodo-a-nodo todavía. Próximo PR: clientes nativos por lenguaje y pruebas cruzadas, después adaptador de eventos.

## Benchmarks
Usar 4 nodos como configuración común inicial, 7 opcional. 3 repeticiones por carga, mismo hardware/condiciones/payload/durabilidad; medir throughput, p50/p95/p99, completadas, fallidas, duplicadas, CPU/memoria, tiempo de recuperación. Límite 600 s por corrida; indicar censura y completadas. Separar benchmark sintético de prueba multicámara. Guardar CSV sin datos biométricos. No inventar resultados.

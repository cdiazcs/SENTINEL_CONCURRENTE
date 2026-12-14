# SENTINEL-D | Base inicial v0.1
Final CC4P1 — UNI — 2026-II | Equipo de 3

Esta versión implementa únicamente transporte TCP nativo interoperable y una prueba de comunicación. No implementa aún IA, cámaras, persistencia, consenso ni tolerancia a fallos. No es el entregable final.

## Entorno
Windows: Git, Python 3.11+, JDK 21 (mínimo de esta base: JDK 8), Go 1.23+. Verificar `git --version`, `python --version`, `javac -version`, `go version`. VS Code opcional. Linux: Ubuntu en VirtualBox, preferiblemente adaptador puente si funciona en la red; usar Ethernet o red local accesible y verificar conectividad. Instalar herramientas antes de desconectar Internet. No se necesita Docker ni dependencias externas para esta base.

## Arranque local (PowerShell, desde la raíz)
Abrir tres terminales:

```powershell
python nodes/python/node.py --host 127.0.0.1 --port 9101
```
```powershell
javac -d build/java nodes/java/Node.java
java -cp build/java Node 127.0.0.1 9102
```
```powershell
go run nodes/go/main.go -host 127.0.0.1 -port 9103
```
En una cuarta terminal:
```powershell
python tests/smoke.py
```
Debe mostrar 3 nodos OK. Cada nodo recibe conexiones concurrentes y responde PING/ECHO. No son aún réplicas de consenso.

## Prueba entre laptops
Cada persona ejecuta su nodo con host `0.0.0.0` en su equipo, conservando el puerto asignado. Obtener IPv4 con `ipconfig` (Linux: `ip addr`). Conectar a la misma red privada; permitir únicamente los puertos necesarios en firewall para perfil privado, no desactivar el firewall. No publicar puertos a Internet. Ejecutar desde cualquiera de las laptops:
```powershell
python tests/smoke.py --targets 192.168.1.10:9101 192.168.1.11:9102 192.168.1.12:9103
```
Reemplazar IP de ejemplo por las reales. Repetir con un nodo en Ubuntu y luego ejecutar cada lenguaje en ambos SO. Registrar evidencias. Si puente Wi-Fi no funciona, usar Ethernet o una configuración de red virtual con conectividad verificada.

## Git
Un integrante crea el repositorio vacío, descomprime esta carpeta y hace el primer commit en main. Ver docs/GIT.md. Los otros clonan el repositorio, no suben copias independientes. Trabajar con PR hacia dev.

## Orden de trabajo
1. Transporte común (esta base) y smoke test en LAN.
2. Definir contrato de eventos y persistencia, luego pruebas con eventos sintéticos.
3. Implementar algoritmos de consenso independientes y pruebas de invariantes.
4. Integrar entrenamiento/testeo multicámara y cliente vigilante, usando solo datos autorizados en entorno controlado.
5. Pruebas de fallos, benchmarks y documentación.

Consultar docs/ROLES.md, docs/RUBRICA.md, docs/ARQUITECTURA.md, common/PROTOCOL.md. No subir fotos, pesos, secretos, binarios ni registros reales a Git. Preparar los pesos por separado para la ejecución offline y consultar cómo entregarlos según las instrucciones del profesor.

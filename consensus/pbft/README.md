# PBFT

Este paquete implementa un modelo en proceso de las fases pre-prepare, prepare
y commit, autentica cada mensaje con HMAC-SHA-256 y requiere `2f` mensajes
prepare y `2f+1` mensajes commit dentro de un conjunto de `3f+1` réplicas.
También permite simular réplicas no disponibles o bizantinas y avanzar de
vista en un punto estable.

La implementación es una base para el módulo Go del integrante 3, no una
integración distribuida lista para producción: el transporte entre procesos,
la gestión segura de claves y la transferencia de peticiones preparadas en un
cambio de vista aún deben acordarse e integrarse con el protocolo común TCP.
El cambio de vista actual solo es válido entre peticiones, después de que no
haya una operación en curso.

## Validar

Desde la raíz del repositorio:

```powershell
go test ./consensus/pbft
```

`NewCluster` exige un conjunto de `3f+1` réplicas y una clave de al menos
32 bytes y distinta por réplica. El modelo centraliza las claves, por lo que
las claves de los tests son solo para laboratorio y no deben reutilizarse en
despliegues.

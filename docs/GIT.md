# Flujo Git (PowerShell)
El responsable inicial crea un repo vacío privado en GitHub, agrega colaboradores y ejecuta desde SENTINEL-D:
```
git init -b main
git add .
git commit -m "chore: base inicial TCP interoperable"
git remote add origin <URL_DEL_REPOSITORIO>
git push -u origin main
git switch -c dev
git push -u origin dev
```
Los demás: `git clone <URL_DEL_REPOSITORIO>`; `cd SENTINEL-D`; `git switch dev`; `git pull --ff-only`.
Cada integrante crea su rama desde dev (una por tarea):
- I1: `feature/python-training`, `feature/python-vision`, `feature/hashgraph`.
- I2: `feature/java-transport`, `feature/raft`, `feature/multipaxos`.
- I3: `feature/go-pbft`, `feature/dashboard`, `feature/benchmark`.
- Compartidas: `feature/integration`, `docs/final` (asignar un responsable).
Ejemplo: `git switch -c feature/java-transport` y `git push -u origin feature/java-transport`.
Para cada PR: `git add .`; `git commit -m "feat: descripcion concreta"`; `git push`. PR hacia dev. Revisar pruebas y evitar que dos personas modifiquen simultáneamente common/PROTOCOL.md. Para actualizar rama: commit primero, `git fetch origin`, `git merge origin/dev`. Resolver conflictos y volver a probar. PR dev → main solo para versiones estables.

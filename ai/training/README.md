# ai/training — Módulo de entrenamiento (I1)

Entrenamiento de modelos de reconocimiento facial para SENTINEL-D, con modo
**secuencial** y **paralelo local multiproceso** (varios procesos en una sola
máquina con agregación ponderada de parámetros), registro/autorización de
participantes, organización del dataset y versionado persistente de modelos.
El entrenamiento distribuido entre varias máquinas todavía no está implementado.

> Restricciones respetadas: solo librerías locales (NumPy, OpenCV), sin Docker,
> sin frameworks de comunicación, sin publicar biometría ni pesos en GitHub.

## Estructura

- `participants.py`: registro, autorización y alta de nuevos participantes.
- `dataset.py`: preparación del dataset, carga de imágenes y dataset sintético temporal.
- `model.py`: clasificador softmax lineal entrenado con descenso de gradiente.
- `model_store.py`: guardado, listado y recarga de versiones de modelo.
- `train_sequential.py`: entrenamiento secuencial.
- `train_parallel.py`: entrenamiento paralelo local con `ProcessPoolExecutor` (workers como procesos de la misma máquina) y agregación ponderada.
- `cli.py`: interfaz de línea de comandos.

Los datos generados viven en `data/` (ignorado por Git):
- `data/participants.json`
- `data/dataset/<pid>/`
- `data/models/<version>/model.npz` y `meta.json`

## Comandos

```powershell
# Dataset sintético temporal (reemplazar por imágenes autorizadas en la demo final)
py -m ai.training.cli init-synth
py -m ai.training.cli count

# Participantes
py -m ai.training.cli register "Nombre"
py -m ai.training.cli list-participants
py -m ai.training.cli authorize <pid> --revoke

# Entrenamiento
py -m ai.training.cli train-sequential --epochs 30 --lr 0.5
py -m ai.training.cli train-parallel --workers 3 --epochs 30 --lr 0.5

# Modelos
py -m ai.training.cli list-models
py -m ai.training.cli reload <version>
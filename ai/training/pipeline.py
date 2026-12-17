import hashlib
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import numpy as np

from .manifest import load_manifest, manifest_hash, read_sample
from .model import train_local
from .model_store import publish_model


def predict_features(W, b, features, labels, centroids, threshold):
    logits = features @ W + b
    indices = np.argmax(logits, axis=1)
    distances = np.sqrt(np.mean((features - centroids[indices]) ** 2, axis=1))
    return [labels[int(index)] if distance <= threshold else None for index, distance in zip(indices, distances)], distances


def evaluate(W, b, X, samples, labels, centroids, threshold):
    start = time.perf_counter()
    predictions, distances = predict_features(W, b, X, labels, centroids, threshold)
    confusion, participants = {}, {}
    correct = errors = false_acceptances = false_rejections = known = unknown = 0
    for sample, prediction in zip(samples, predictions):
        expected = None if sample['split'] == 'unknown' else sample['pid']
        ok = prediction == expected
        correct += int(ok)
        errors += int(not ok)
        known += int(expected is not None)
        unknown += int(expected is None)
        false_acceptances += int(expected is None and prediction is not None)
        false_rejections += int(expected is not None and prediction is None)
        row = confusion.setdefault(expected or 'unknown', {})
        row[prediction or 'rejected'] = row.get(prediction or 'rejected', 0) + 1
        record = participants.setdefault(sample['pid'], {'correct': 0, 'errors': 0})
        record['correct' if ok else 'errors'] += 1
    return dict(accuracy=correct / len(samples) if samples else None, correct=correct, errors=errors,
                false_acceptances=false_acceptances, false_rejections=false_rejections,
                false_acceptance_rate=false_acceptances / unknown if unknown else None,
                false_rejection_rate=false_rejections / known if known else None,
                known=known, unknown=unknown, confusion=confusion, per_participant=participants,
                inference_s=time.perf_counter() - start)


def train(root, mode='sequential', workers=1, endpoints=None, token=None, epochs=30, lr=.5, reg=1e-4,
          seed=0, save=True, job=None, scheduler=None, on_progress=None):
    if mode not in ('sequential', 'concurrent', 'distributed') or not 1 <= workers <= 8:
        raise ValueError('modo o cantidad de workers inválidos')
    if not 1 <= epochs <= 10000 or not 0 < lr <= 10 or not 0 <= reg <= 1:
        raise ValueError('parámetros inválidos')
    start = time.perf_counter()
    manifest = load_manifest(root)
    dataset_hash = manifest_hash(manifest)
    loaded = time.perf_counter()
    samples = sorted(manifest['samples'], key=lambda sample: sample['id'])
    results = {}
    if mode == 'distributed':
        from .scheduler import Scheduler
        scheduler = scheduler or Scheduler(endpoints or [], token)
        results = scheduler.run(job or uuid.uuid4().hex, manifest, dataset_hash)
    else:
        def extract(sample):
            return sample['id'], read_sample(root, sample, manifest['kind'])
        if mode == 'sequential':
            for sample in samples:
                key, features = extract(sample)
                results[key] = features
                if on_progress:
                    on_progress(len(results), len(samples))
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                for key, features in pool.map(extract, samples):
                    results[key] = features
                    if on_progress:
                        on_progress(len(results), len(samples))
    processed = time.perf_counter()
    if set(results) != {sample['id'] for sample in samples}:
        raise ValueError('faltan características o hay muestras desconocidas')
    labels = sorted({sample['pid'] for sample in samples if sample['split'] == 'train'})
    train_samples = [sample for sample in samples if sample['split'] == 'train']
    test_samples = [sample for sample in samples if sample['split'] != 'train']
    X = np.stack([results[sample['id']] for sample in train_samples])
    y = np.asarray([labels.index(sample['pid']) for sample in train_samples])
    aggregate = time.perf_counter()
    W, b, count, loss = train_local(X, y, len(labels), epochs, lr, reg, seed)
    trained = time.perf_counter()
    centroids = np.stack([X[y == index].mean(axis=0) for index in range(len(labels))])
    train_distances = np.sqrt(np.mean((X - centroids[y]) ** 2, axis=1))
    threshold = max(float(np.quantile(train_distances, .99)) * 1.2, .05)
    evaluation = evaluate(W, b, np.stack([results[s['id']] for s in test_samples]), test_samples,
                          labels, centroids, threshold) if test_samples else None
    metrics = dict(mode=mode, workers=len(endpoints or []) if mode == 'distributed' else (workers if mode == 'concurrent' else 1),
                   dataset_hash=dataset_hash, dataset_kind=manifest['kind'], facial_evaluation='PENDING' if manifest['kind'] == 'synthetic' else 'LABORATORY',
                   n_train=count, n_evaluation=len(test_samples), n_participants=len(labels), epochs=epochs, lr=lr, reg=reg, seed=seed,
                   train_loss=loss, evaluation=evaluation, data_load_verify_s=loaded-start,
                   preprocessing_extraction_transfer_s=processed-loaded, aggregation_s=aggregate-processed,
                   training_s=trained-aggregate, centroids=centroids.tolist(), rejection_threshold=threshold,
                   rejection_distance='RMS pixels normalizados al centroide de la clase predicha',
                   weights_hash=hashlib.sha256(W.tobytes()+b.tobytes()).hexdigest(),
                   parallel_scope='preprocesamiento y extracción; ajuste softmax global centralizado')
    if scheduler:
        metrics.update(rpc_elapsed_sum_s=scheduler.rpc_elapsed_s, worker_processing_sum_s=scheduler.worker_processing_s,
                       communication_overhead_sum_s=max(0., scheduler.rpc_elapsed_s-scheduler.worker_processing_s))
    before_save = time.perf_counter()
    meta = publish_model(W, b, labels, metrics) if save else None
    end = time.perf_counter()
    metrics.update(persistence_s=end-before_save, total_s=end-start, throughput_samples=len(samples)/(end-start))
    return metrics, meta, (W, b)

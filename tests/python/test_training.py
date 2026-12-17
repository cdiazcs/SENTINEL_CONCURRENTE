import copy
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import numpy as np
from ai.training.manifest import create_fixture, load_manifest, manifest_hash, read_sample
from ai.training.pipeline import train
from ai.training.model_store import load_active
from ai.training.participants import authorize_participant
from ai.training.protocol import seal, unseal
from ai.vision.recognizer import Recognizer


class TrainingTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='sentinel-training-')
        self.env = patch.dict(os.environ, SENTINEL_DATA_DIR=self.temp.name)
        self.env.start()
        self.root = Path(self.temp.name) / 'dataset'
        self.manifest = create_fixture(self.root)

    def tearDown(self):
        self.env.stop()
        self.temp.cleanup()

    def write(self, manifest):
        (self.root / 'manifest.json').write_text(json.dumps(manifest))

    def test_tr01_manifest_and_partition(self):
        manifest = load_manifest(self.root)
        self.assertEqual(manifest_hash(self.manifest), manifest_hash(manifest))
        training = {s['sha256'] for s in manifest['samples'] if s['split'] == 'train'}
        evaluation = {s['sha256'] for s in manifest['samples'] if s['split'] == 'evaluation'}
        self.assertFalse(training & evaluation)

    def test_tr02_revoked_participant(self):
        authorize_participant('fixture_00', False)
        with self.assertRaises(ValueError):
            load_manifest(self.root)

    def test_tr03_duplicate_id_and_image(self):
        manifest = copy.deepcopy(self.manifest)
        manifest['samples'].append(manifest['samples'][0])
        self.write(manifest)
        with self.assertRaises(ValueError):
            load_manifest(self.root)

    def test_tr04_path_traversal(self):
        self.manifest['samples'][0]['path'] = '../outside.pgm'
        self.write(self.manifest)
        with self.assertRaises(ValueError):
            load_manifest(self.root)

    def test_tr05_corrupt_and_missing_image(self):
        path = self.root / self.manifest['samples'][0]['path']
        path.write_bytes(b'corrupt')
        with self.assertRaises(ValueError):
            load_manifest(self.root)
        path.unlink()
        with self.assertRaises(ValueError):
            load_manifest(self.root)

    def test_tr06_features_are_pixels_not_embeddings(self):
        features = read_sample(self.root, self.manifest['samples'][0], 'synthetic')
        self.assertEqual(features.shape, (1024,))
        self.assertTrue(np.isfinite(features).all())
        self.assertTrue(np.all((features >= 0) & (features <= 1)))

    def test_tr07_equivalence_local_modes(self):
        baseline, _, (W, b) = train(self.root, save=False)
        for workers in (1, 2, 4):
            metrics, _, (other_W, other_b) = train(self.root, 'concurrent', workers, save=False)
            np.testing.assert_array_equal(W, other_W)
            np.testing.assert_array_equal(b, other_b)
            self.assertEqual(metrics['weights_hash'], baseline['weights_hash'])

    def test_tr08_publish_load_and_unknown_rejection(self):
        metrics, meta, _ = train(self.root)
        self.assertEqual(meta['version'], load_active()[2]['version'])
        recognizer = Recognizer()
        labels, distances = recognizer.predict_features(np.ones((1, 1024), np.float32))
        self.assertEqual(labels, [None])
        self.assertGreater(distances[0], metrics['rejection_threshold'])
        self.assertEqual(metrics['facial_evaluation'], 'PENDING')

    def test_tr09_failed_publication_preserves_current(self):
        _, meta, _ = train(self.root)
        with patch('ai.training.model_store.save_model', side_effect=OSError('fallo')):
            with self.assertRaises(OSError):
                train(self.root)
        self.assertEqual(load_active()[2]['version'], meta['version'])

    def test_tr10_corrupt_model_keeps_previous_in_memory(self):
        _, meta, _ = train(self.root)
        recognizer = Recognizer()
        path = Path(self.temp.name) / 'models' / meta['version'] / 'model.npz'
        path.write_bytes(b'corrupt')
        with self.assertRaises(ValueError):
            recognizer.reload_active()
        self.assertEqual(recognizer.meta['version'], meta['version'])

    def test_tr11_authenticated_protocol_and_hash(self):
        token = 'x' * 64
        sealed = seal({'kind': 'HEARTBEAT'}, token)
        self.assertEqual(unseal(sealed, token)['kind'], 'HEARTBEAT')
        with self.assertRaises(ValueError):
            unseal(sealed, 'y' * 64)
        sealed['body']['kind'] = 'TASK_ASSIGN'
        with self.assertRaises(ValueError):
            unseal(sealed, token)

    def test_tr12_no_dataset_overwrite(self):
        with self.assertRaises(FileExistsError):
            create_fixture(self.root)

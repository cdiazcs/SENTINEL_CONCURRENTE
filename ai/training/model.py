import numpy as np

class SoftmaxClassifier:
    def __init__(self, n_features: int, n_classes: int, seed: int = 0):
        rng = np.random.default_rng(seed)
        self.W = rng.normal(0, 0.01, size=(n_features, n_classes)).astype(np.float32)
        self.b = np.zeros((n_classes,), dtype=np.float32)

    def logits(self, X):
        return X @ self.W + self.b

    def predict(self, X):
        return np.argmax(self.logits(X), axis=1)

    def accuracy(self, X, y):
        if len(y) == 0:
            return 0.0
        return float((self.predict(X) == y).mean())

    def loss_grad(self, X, y, reg=1e-4):
        n = X.shape[0]
        z = self.logits(X)
        z = z - z.max(axis=1, keepdims=True)
        exp = np.exp(z)
        probs = exp / exp.sum(axis=1, keepdims=True)
        loss = -np.log(probs[np.arange(n), y] + 1e-12).mean()
        loss += reg * (self.W ** 2).sum()
        dZ = probs
        dZ[np.arange(n), y] -= 1.0
        dZ /= n
        dW = X.T @ dZ + 2 * reg * self.W
        db = dZ.sum(axis=0)
        return float(loss), dW.astype(np.float32), db.astype(np.float32)

def train_local(X, y, n_classes, epochs=30, lr=0.5, reg=1e-4, seed=0):
    model = SoftmaxClassifier(X.shape[1], n_classes, seed=seed)
    for _ in range(epochs):
        loss, dW, db = model.loss_grad(X, y, reg)
        model.W -= lr * dW
        model.b -= lr * db
    loss, _, _ = model.loss_grad(X, y, reg)
    return model.W, model.b, int(len(y)), float(loss)
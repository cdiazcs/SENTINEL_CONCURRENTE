package sentinel.storage;

import java.io.IOException;

// Punto de inyección de fallos de disco. El servidor usa NONE; solo las pruebas simulan errores.
@FunctionalInterface
public interface StorageFaults {
    StorageFaults NONE = what -> { };

    // Se llama justo antes de cada force o publicación de metadatos; lanzar IOException simula el fallo.
    void beforeSync(String what) throws IOException;
}

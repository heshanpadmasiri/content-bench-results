package tokenbench;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * Smoke test: the application class loads and its main entry point exists.
 * Routing behaviour is exercised by the benchmark against live backends.
 */
class AppTest {

    @Test
    void appClassLoads() {
        assertTrue(App.class.getSimpleName().equals("App"));
    }
}

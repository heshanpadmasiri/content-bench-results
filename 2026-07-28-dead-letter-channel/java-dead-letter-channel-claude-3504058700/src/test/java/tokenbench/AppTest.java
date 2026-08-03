package tokenbench;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class AppTest {
    @Test
    void appClassLoads() {
        assertTrue(App.class.getName().endsWith("App"));
    }
}

package org.interseguro.beam.config;

import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

/**
 * Pruebas unitarias para la clase Config
 */
public class ConfigTest {

    private Config config;

    @Before
    public void setUp() {
        config = new Config();
    }

    @Test
    public void testSetAndGetAdminPassword() {
        String expectedPassword = "testPassword123";
        config.setAdminPassword(expectedPassword);
        assertEquals(expectedPassword, config.getAdminPassword());
    }

    @Test
    public void testSetAndGetAdminUser() {
        String expectedUser = "adminUser";
        config.setAdminUser(expectedUser);
        assertEquals(expectedUser, config.getAdminUser());
    }

    @Test
    public void testSetAndGetHost() {
        String expectedHost = "localhost";
        config.setHost(expectedHost);
        assertEquals(expectedHost, config.getHost());
    }

    @Test
    public void testSetAndGetAdminPort() {
        int expectedPort = 8080;
        config.setAdminPort(expectedPort);
        assertEquals(expectedPort, config.getAdminPort());
    }

    @Test
    public void testToString() {
        config.setAdminUser("testUser");
        config.setAdminPassword("testPass");
        config.setHost("testHost");
        config.setAdminPort(5432);

        String result = config.toString();
        
        assertTrue(result.contains("testUser"));
        assertTrue(result.contains("testPass"));
        assertTrue(result.contains("testHost"));
        assertTrue(result.contains("5432"));
    }

    @Test
    public void testConfigWithNullValues() {
        assertNull(config.getAdminUser());
        assertNull(config.getAdminPassword());
        assertNull(config.getHost());
        assertEquals(0, config.getAdminPort());
    }

    @Test
    public void testConfigInitialization() {
        Config newConfig = new Config();
        assertNotNull(newConfig);
    }
}


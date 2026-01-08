package org.interseguro.beam.config;

import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;

import java.io.*;
import java.nio.file.Path;
import java.nio.file.Paths;

public class ConfigHandler {
    //https://dev.to/kooin/how-to-manage-your-configuration-file-with-yaml-in-java-programmatically-298o
    public static final Path configPath = Paths.get("./config.yml");
    private static ConfigHandler configHandler;
    Config config;

    /**
     * Get instance of ConfigHandler
     * @return
     * @throws FileNotFoundException
     */
    public static ConfigHandler getInstance() throws FileNotFoundException {
        return getInstance(configPath);
    }

    /**
     * Get instance of ConfigHandler
     * @param configPath
     * @return
     * @throws FileNotFoundException
     */
    public static ConfigHandler getInstance(Path configPath) throws FileNotFoundException {
        if(configHandler == null) {
            configHandler = new ConfigHandler(configPath);
        }
        return configHandler;
    }

    /**
     * Constructor
     * @param configPath
     * @throws FileNotFoundException
     */
    private ConfigHandler(Path configPath) throws FileNotFoundException {
        this.config = loadConfig(configPath);
    }

    /**
     * Load config.yml
     * @param configPath
     * @throws FileNotFoundException
     */
    public Config loadConfig(Path configPath) throws FileNotFoundException {
        Constructor constructor = new Constructor(Config.class);
        Yaml yaml = new Yaml(constructor);

//        Path configPath2 = Paths.get("D:\\Pruebas\\Data\\DataFlow\\dataflow2\\is-dataflow-vidacash-update\\src\\main\\resources\\config_dev.yml");
//        Path configPath2 = Paths.get("config_dev.yml");
//        return yaml.load(new FileInputStream(configPath2.toFile()));


        ClassLoader classLoader = getClass().getClassLoader();

        String file1 = classLoader.getResource("config_dev.yml").getFile();
        File file = new File(file1);
        InputStream inputStream = new FileInputStream(file);
        return yaml.load(new FileInputStream(file));

//        Path configPath2 = Paths.get("src/main/java/org/interseguro/beam/files/config_uat.yml");
//        return yaml.load(new FileInputStream(configPath2.toFile()));

//        File file = new File("/org/interseguro/beam/files/config_uat.yml");
//        InputStream inputStream = new FileInputStream(file);
//        return yaml.load(new FileInputStream(file));

    }

    /**
     * Dump config to config.yml
     * @throws IllegalArgumentException
     * @throws IllegalAccessException
     * @throws IOException
     */
    public void dumpConfig() throws IllegalArgumentException, IllegalAccessException, IOException {
        dumpConfig(this.config, this.configPath);
    }

    /**
     * Dump config to config.yml
     * @param configPath
     * @throws IllegalArgumentException
     * @throws IllegalAccessException
     * @throws IOException
     */
    public void dumpConfig(Config config, Path configPath) throws IllegalArgumentException, IllegalAccessException, IOException {
        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        options.setPrettyFlow(true);
        Yaml yml = new Yaml(options);
        yml.dump(config, new FileWriter(configPath.toFile()));
    }

    /**
     * Get config object
     * @return
     */
    public Config getConfig() {
        return this.config;
    }
}

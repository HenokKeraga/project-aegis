package com.aegis.mcp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;

import java.util.HashMap;
import java.util.Map;

@SpringBootApplication(exclude = {DataSourceAutoConfiguration.class})
public class AegisMcpApplication {
    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(AegisMcpApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);

        // SYSTEM LEVERAGE: Suppress framework-level text pollution to prevent OS pipe blockages
        Map<String, Object> props = new HashMap<>();
        props.put("spring.main.banner-mode", "off"); // Kill the large ASCII banner graphics
        props.put("logging.level.root", "OFF");      // Kill all internal framework logging cascades
        app.setDefaultProperties(props);

        app.run(args);
    }
}
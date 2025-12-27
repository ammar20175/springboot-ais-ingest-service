package com.ammar.aisingestservice;

import com.ammar.aisingestservice.config.AppProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(AppProperties.class)
public class AisIngestServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(AisIngestServiceApplication.class, args);
	}

}

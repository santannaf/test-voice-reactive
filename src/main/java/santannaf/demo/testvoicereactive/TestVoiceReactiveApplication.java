package santannaf.demo.testvoicereactive;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class TestVoiceReactiveApplication {

    static void main(String[] args) {
        SpringApplication.run(TestVoiceReactiveApplication.class, args);
    }
}

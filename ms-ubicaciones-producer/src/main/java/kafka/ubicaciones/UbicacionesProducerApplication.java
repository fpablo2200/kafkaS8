package kafka.ubicaciones;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class UbicacionesProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(UbicacionesProducerApplication.class, args);
    }
}

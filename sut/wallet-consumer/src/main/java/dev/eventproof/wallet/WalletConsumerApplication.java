package dev.eventproof.wallet;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class WalletConsumerApplication {

	public static void main(String[] args) {
		SpringApplication.run(WalletConsumerApplication.class, args);
	}

}

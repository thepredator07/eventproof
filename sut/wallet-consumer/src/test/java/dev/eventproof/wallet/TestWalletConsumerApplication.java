package dev.eventproof.wallet;

import org.springframework.boot.SpringApplication;

public class TestWalletConsumerApplication {

	public static void main(String[] args) {
		SpringApplication.from(WalletConsumerApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}

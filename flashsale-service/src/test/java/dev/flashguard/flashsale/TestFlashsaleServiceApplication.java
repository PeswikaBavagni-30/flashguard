package dev.flashguard.flashsale;

import org.springframework.boot.SpringApplication;

public class TestFlashsaleServiceApplication {

	public static void main(String[] args) {
		SpringApplication.from(FlashsaleServiceApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}

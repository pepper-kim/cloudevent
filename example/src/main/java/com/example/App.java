package com.example;

import com.example.infrastructure.kafka.KafkaProducerService;
import com.example.resource.OrderResource;
import com.google.inject.Guice;
import com.google.inject.Injector;
import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Environment;

public class App extends Application<AppConfiguration> {

    public static void main(String[] args) throws Exception {
        new App().run(args);
    }

    @Override
    public void run(AppConfiguration config, Environment environment) {
        Injector injector = Guice.createInjector(new AppModule(config.getKafka()));

        environment.lifecycle().manage(injector.getInstance(KafkaProducerService.class));
        environment.jersey().register(injector.getInstance(OrderResource.class));
    }
}

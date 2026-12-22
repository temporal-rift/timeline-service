package io.github.temporalrift.timeline;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noFields;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.annotation.Order;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@AnalyzeClasses(packages = "io.github.temporalrift.timeline", importOptions = ImportOption.DoNotIncludeTests.class)
public class ArchitectureTest {

    @ArchTest
    static final ArchRule domain_must_not_depend_on_spring_or_persistence = noClasses()
            .that()
            .resideInAPackage("..domain..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("org.springframework..", "jakarta.persistence..", "lombok..")
            .as("Domain layer must be plain Java — no Spring, JPA, or Lombok");

    @ArchTest
    static final ArchRule application_must_not_depend_on_infrastructure = noClasses()
            .that()
            .resideInAPackage("..application..")
            .should()
            .dependOnClassesThat()
            .resideInAPackage("..infrastructure..")
            .as("Application layer must not depend on infrastructure");

    @ArchTest
    static final ArchRule driven_ports_must_only_be_implemented_in_infrastructure = noClasses()
            .that()
            .resideOutsideOfPackage("..infrastructure.adapter.out..")
            .should()
            .implement(resideInAPackage("..domain.port.out.."))
            .as("Driven ports must only be implemented in infrastructure.adapter.out");

    @ArchTest
    static final ArchRule no_field_injection = noFields()
            .should()
            .beAnnotatedWith(Autowired.class)
            .as("Use constructor injection — never @Autowired on fields");

    @ArchTest
    static final ArchRule persistence_uses_repository_boundaries = noClasses()
            .should()
            .dependOnClassesThat()
            .haveFullyQualifiedName("jakarta.persistence.EntityManager")
            .as("Keep persistence operations behind Spring Data repositories");

    @ArchTest
    static final ArchRule jdbc_client_is_limited_to_schema_maintenance = noClasses()
            .that()
            .doNotHaveSimpleName("GameplayDiscardAdapter")
            .should()
            .dependOnClassesThat()
            .haveFullyQualifiedName("org.springframework.jdbc.core.simple.JdbcClient")
            .as("Use Spring Data for mapped persistence operations");

    @ArchTest
    static final ArchRule rest_advices_must_declare_explicit_order = classes()
            .that()
            .areAnnotatedWith(RestControllerAdvice.class)
            .should()
            .beAnnotatedWith(Order.class)
            .as("Every @RestControllerAdvice must declare @Order(RestAdviceOrder.MODULE)");
}

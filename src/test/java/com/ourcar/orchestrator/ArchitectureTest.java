package com.ourcar.orchestrator;

import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ImportOption;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.assertj.core.api.Assertions.assertThat;

@AnalyzeClasses(packages = "com.ourcar.orchestrator", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {
    @ArchTest
    static void dynamoSdkIsIsolatedFromAdaptersAndMessaging(JavaClasses classes) {
        //arrange
        var rule = noClasses().that().resideOutsideOfPackages("..persistence.repository..", "..infrastructure.configuration..")
                .should().dependOnClassesThat().resideInAPackage("software.amazon.awssdk.services.dynamodb..");

        //act
        var result = rule.evaluate(classes);

        //assert
        assertThat(result.hasViolation()).as("%s", result.getFailureReport()).isFalse();
    }

    @ArchTest
    static void internalAdaptersDoNotDependOnUseCaseImplementations(JavaClasses classes) {
        //arrange
        var rule = noClasses()
                .that().resideInAnyPackage("..interfaceadapter..", "..presenter..", "..usecase.inputport..")
                .should().dependOnClassesThat().resideInAPackage("..core.usecase");

        //act
        var result = rule.evaluate(classes);

        //assert
        assertThat(result.hasViolation()).as("%s", result.getFailureReport()).isFalse();
    }

    @ArchTest
    static void coreIsPureJava(JavaClasses classes) {
        //arrange
        var rule = noClasses().that().resideInAPackage("..core..")
                .should().dependOnClassesThat().resideOutsideOfPackages("java..", "..core..");

        //act
        var result = rule.evaluate(classes);

        //assert
        assertThat(result.hasViolation()).as("%s", result.getFailureReport()).isFalse();
    }

    @ArchTest
    static void internalAdaptersAreFrameworkFree(JavaClasses classes) {
        //arrange
        var rule = noClasses()
                .that().resideInAnyPackage("..interfaceadapter..", "..presenter..")
                .should().dependOnClassesThat().resideOutsideOfPackages(
                        "java..", "..core..", "..interfaceadapter..", "..presenter..");

        //act
        var result = rule.evaluate(classes);

        //assert
        assertThat(result.hasViolation()).as("%s", result.getFailureReport()).isFalse();
    }
}

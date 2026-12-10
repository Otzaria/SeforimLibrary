plugins {
    alias(libs.plugins.multiplatform)
    alias(libs.plugins.kotlinx.serialization)
}

// Generator forked-JVM heap. Honors -PgeneratorHeap=… (CI lowers it on 16 GB runners).
// Default 10g matches local workstation use; CI sets 5g via the workflow.
val generatorHeap: String = (project.findProperty("generatorHeap") as String?)
    ?: System.getenv("SEFORIM_GENERATOR_HEAP")
    ?: "10g"


kotlin {
    jvmToolchain(libs.versions.jvmToolchain.get().toInt())

    jvm()

    sourceSets {
        commonMain.dependencies {
            api(project(":core"))
            api(project(":dao"))
            implementation(project(":generator-common"))

            implementation(libs.kotlinx.coroutines.core)
            implementation(libs.kotlinx.coroutines.test)
            implementation(libs.kotlinx.serialization.json)
            implementation(libs.kermit)
            implementation(libs.jsoup)
            implementation(libs.slf4j.simple)
        }

        commonTest.dependencies {
            implementation(kotlin("test"))
        }

        jvmMain.dependencies {
            implementation(libs.kotlinx.coroutines.swing)
            implementation(libs.sqlDelight.driver.sqlite)
        }
    }
}

// Download the latest (or the -Pacronymizer* pinned) Acronymizer DB into build/acronymizer/acronymizer.db
tasks.register<JavaExec>("downloadAcronymizer") {
    group = "application"
    description = "Download latest SeforimAcronymizer .db (used to populate book acronyms) into build/acronymizer/acronymizer.db"

    dependsOn("jvmJar")
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.DownloadAcronymizerKt")
    classpath = files(tasks.named("jvmJar")) + configurations.getByName("jvmRuntimeClasspath")

    jvmArgs = listOf("-Xmx512m")
    // -PacronymizerTag/-PacronymizerAsset/-PacronymizerSha256 (all or none): a release resolved once per run.
    listOf("acronymizerTag", "acronymizerAsset", "acronymizerSha256").forEach { key ->
        project.findProperty(key)?.let { systemProperty(key, it.toString()) }
    }
}

// Alias: clearer name for the Acronymizer DB download task
tasks.register("downloadAcronymizerDb") {
    group = "application"
    description = "Alias for :otzariasqlite:downloadAcronymizer (downloads acronymizer.db used for book acronyms)."
    dependsOn("downloadAcronymizer")
}

// Download latest Otzaria source into build/otzaria/source
tasks.register<JavaExec>("downloadOtzaria") {
    group = "application"
    description = "Download latest otzaria-library zip and extract to build/otzaria/source"

    dependsOn("jvmJar")
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.DownloadOtzariaKt")
    classpath = files(tasks.named("jvmJar")) + configurations.getByName("jvmRuntimeClasspath")

    jvmArgs = listOf("-Xmx512m")
}

// Phase 1: generate categories/books/lines only
// Usage:
//   ./gradlew :otzariasqlite:generateLines -PseforimDb=/path/to.db -PsourceDir=/path/to/otzaria [-PacronymDb=/path/acronymizer.db]
tasks.register<JavaExec>("generateLines") {
    group = "application"
    description = "Phase 1: categories/books/lines only."

    dependsOn("jvmJar")
    dependsOn("downloadAcronymizer")
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.GenerateLinesKt")
    classpath = files(tasks.named("jvmJar")) + configurations.getByName("jvmRuntimeClasspath")

    // Always provide a default DB path under build/ so no -PseforimDb is needed
    val defaultDbPath = if (project.hasProperty("seforimDb")) {
        project.property("seforimDb") as String
    } else {
        rootProject.layout.buildDirectory.file("seforim.db").get().asFile.absolutePath
    }
    val defaultAcronymDb = layout.buildDirectory.file("acronymizer/acronymizer.db").get().asFile.absolutePath
    // In-memory DB generation enabled by default (override with -PinMemoryDb=false)
    val inMemory = project.findProperty("inMemoryDb") != "false"
    val cliDbPath = if (inMemory) ":memory:" else defaultDbPath
    // arg0: DB path only; sourceDir omitted so Kotlin will auto-download Otzaria
    args(cliDbPath)

    // Provide acronym DB via system property so Kotlin picks it up
    if (project.hasProperty("acronymDb")) {
        systemProperty("acronymDb", project.property("acronymDb") as String)
    } else {
        systemProperty("acronymDb", defaultAcronymDb)
    }

    if (project.hasProperty("sourceDir")) {
        systemProperty("sourceDir", project.property("sourceDir") as String)
    }
    if (project.hasProperty("appendExistingDb")) {
        systemProperty("appendExistingDb", project.property("appendExistingDb") as String)
    }
    if (project.hasProperty("baseDb")) {
        systemProperty("baseDb", project.property("baseDb") as String)
    }
    // The ONLY way past a missing base DB — see DbPublish.allowEmptyBase().
    if (project.hasProperty("allowEmptyBase")) {
        systemProperty("allowEmptyBase", project.property("allowEmptyBase") as String)
    }

    // If in-memory DB is used, persist destination (default to build/seforim.db)
    if (inMemory) {
        if (project.hasProperty("persistDb")) {
            systemProperty("persistDb", project.property("persistDb") as String)
        } else {
            systemProperty("persistDb", defaultDbPath)
        }
    }

    jvmArgs = listOf(
        "-Xmx$generatorHeap",
        "-XX:+UseG1GC",
        "-XX:MaxGCPauseMillis=200",
        "--enable-native-access=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector"
    )
}

// Phase 2: process links only
// Usage:
//   ./gradlew :otzariasqlite:generateLinks -PseforimDb=/path/to.db -PsourceDir=/path/to/otzaria
tasks.register<JavaExec>("generateLinks") {
    group = "application"
    description = "Phase 2: process links only."

    dependsOn("jvmJar")
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.GenerateLinksKt")
    classpath = files(tasks.named("jvmJar")) + configurations.getByName("jvmRuntimeClasspath")

    // Default DB path in build/
    val defaultDbPath = if (project.hasProperty("seforimDb")) {
        project.property("seforimDb") as String
    } else {
        rootProject.layout.buildDirectory.file("seforim.db").get().asFile.absolutePath
    }
    // In-memory DB generation enabled by default (override with -PinMemoryDb=false)
    val inMemory = project.findProperty("inMemoryDb") != "false"
    val cliDbPath = if (inMemory) ":memory:" else defaultDbPath
    args(cliDbPath)

    if (inMemory) {
        if (project.hasProperty("persistDb")) {
            systemProperty("persistDb", project.property("persistDb") as String)
        } else {
            systemProperty("persistDb", defaultDbPath)
        }
        // Seed from base DB on disk by default
        systemProperty(
            "baseDb",
            when {
                project.hasProperty("baseDb") -> project.property("baseDb") as String
                project.hasProperty("seforimDb") -> project.property("seforimDb") as String
                else -> defaultDbPath
            }
        )
    }
    // The ONLY way past a missing base DB — see DbPublish.allowEmptyBase().
    if (project.hasProperty("allowEmptyBase")) {
        systemProperty("allowEmptyBase", project.property("allowEmptyBase") as String)
    }

    if (project.hasProperty("sourceDir")) {
        systemProperty("sourceDir", project.property("sourceDir") as String)
    }

    jvmArgs = listOf(
        "-Xmx$generatorHeap",
        "-XX:+UseG1GC",
        "-XX:MaxGCPauseMillis=200",
        "--enable-native-access=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector"
    )
}

// Append Otzaria content into an existing DB (seeded from the DB itself).
// This is the recommended phase-1 task after :sefariasqlite:generateSefariaSqlite.
tasks.register<JavaExec>("appendOtzariaLines") {
    group = "application"
    description = "Phase 1: append Otzaria categories/books/lines into an existing SQLite DB."

    dependsOn("jvmJar")
    dependsOn("downloadAcronymizer")
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.GenerateLinesKt")
    classpath = files(tasks.named("jvmJar")) + configurations.getByName("jvmRuntimeClasspath")

    val defaultDbPath = rootProject.layout.buildDirectory.file("seforim.db").get().asFile.absolutePath
    val baseDb = when {
        project.hasProperty("baseDb") -> project.property("baseDb") as String
        project.hasProperty("seforimDb") -> project.property("seforimDb") as String
        else -> defaultDbPath
    }
    val persistDb = if (project.hasProperty("persistDb")) project.property("persistDb") as String else baseDb

    // Match generateLines/generateLinks: retain the RAM default, but let callers
    // choose a disk candidate to avoid holding/copying the full base in RAM.
    // Both CLI paths verify and publish the DB/build_state pair atomically.
    val inMemory = project.findProperty("inMemoryDb") != "false"
    args(if (inMemory) ":memory:" else persistDb)
    systemProperty("appendExistingDb", "true")
    systemProperty("baseDb", baseDb)
    systemProperty("persistDb", persistDb)
    // The ONLY way past a missing base DB — see DbPublish.allowEmptyBase().
    if (project.hasProperty("allowEmptyBase")) {
        systemProperty("allowEmptyBase", project.property("allowEmptyBase") as String)
    }
    // Accept previous books changing id instead of failing (see BookIdContinuity).
    if (project.hasProperty("allowBookIdLoss")) {
        systemProperty("allowBookIdLoss", project.property("allowBookIdLoss") as String)
    }

    val defaultAcronymDb = layout.buildDirectory.file("acronymizer/acronymizer.db").get().asFile.absolutePath
    if (project.hasProperty("acronymDb")) {
        systemProperty("acronymDb", project.property("acronymDb") as String)
    } else {
        systemProperty("acronymDb", defaultAcronymDb)
    }
    if (project.hasProperty("sourceDir")) {
        systemProperty("sourceDir", project.property("sourceDir") as String)
    }

    jvmArgs = listOf(
        "-Xmx$generatorHeap",
        "-XX:+UseG1GC",
        "-XX:MaxGCPauseMillis=200",
        "--enable-native-access=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector"
    )
}

// Append Otzaria links into an existing DB (seeded from the DB itself).
tasks.register<JavaExec>("appendOtzariaLinks") {
    group = "application"
    description = "Phase 2: append Otzaria links into an existing SQLite DB (requires lines/books to exist)."

    dependsOn("jvmJar")
    dependsOn("appendOtzariaLines")
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.GenerateLinksKt")
    classpath = files(tasks.named("jvmJar")) + configurations.getByName("jvmRuntimeClasspath")

    val defaultDbPath = rootProject.layout.buildDirectory.file("seforim.db").get().asFile.absolutePath
    val baseDb = when {
        project.hasProperty("baseDb") -> project.property("baseDb") as String
        project.hasProperty("seforimDb") -> project.property("seforimDb") as String
        else -> defaultDbPath
    }
    val persistDb = if (project.hasProperty("persistDb")) project.property("persistDb") as String else baseDb

    val inMemory = project.findProperty("inMemoryDb") != "false"
    args(if (inMemory) ":memory:" else persistDb)
    // baseDb == persistDb on purpose: phase 2 appends links to the DB phase 1
    // produced and publishes it back over the same path (atomically — see
    // DbPublish). GenerateLinks refuses to run when that file is missing.
    systemProperty("baseDb", persistDb)
    systemProperty("persistDb", persistDb)
    // The ONLY way past a missing base DB — see DbPublish.allowEmptyBase().
    if (project.hasProperty("allowEmptyBase")) {
        systemProperty("allowEmptyBase", project.property("allowEmptyBase") as String)
    }

    if (project.hasProperty("sourceDir")) {
        systemProperty("sourceDir", project.property("sourceDir") as String)
    }

    jvmArgs = listOf(
        "-Xmx$generatorHeap",
        "-XX:+UseG1GC",
        "-XX:MaxGCPauseMillis=200",
        "--enable-native-access=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector"
    )
}

tasks.register("appendOtzaria") {
    group = "application"
    description = "Append Otzaria lines + links into an existing DB (wrapper task)."
    dependsOn("appendOtzariaLinks")
}

// Generate links between Havrouta commentaries and Talmud tractates
// Usage:
//   ./gradlew :otzariasqlite:generateHavroutaLinks -PseforimDb=/path/to.db
tasks.register<JavaExec>("generateHavroutaLinks") {
    group = "application"
    description = "Generate links between Havrouta commentaries and their corresponding Talmud tractates."

    dependsOn("jvmJar")
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.GenerateHavroutaLinksKt")
    classpath = files(tasks.named("jvmJar")) + configurations.getByName("jvmRuntimeClasspath")

    val defaultDbPath = if (project.hasProperty("seforimDb")) {
        project.property("seforimDb") as String
    } else {
        rootProject.layout.buildDirectory.file("seforim.db").get().asFile.absolutePath
    }
    args(defaultDbPath)

    if (project.hasProperty("sourceDir")) {
        systemProperty("sourceDir", project.property("sourceDir") as String)
    }

    // Bumped from 4g → 10g: the IdAllocator now loads a fully populated
    // id_lookup (author/topic/pub_place/pub_date/toc_text) on top of the
    // existing book/line/tocEntry/link tables, and 4g started OOM-ing
    // once tocText was properly tracked (113k+ entries).
    jvmArgs = listOf(
        "-Xmx$generatorHeap",
        "-XX:+UseG1GC"
    )
}

// Deliberately opt-in: synthetic DB parity + phase/memory measurements, no timing assertions.
tasks.register<JavaExec>("generatorPipelineProbe") {
    group = "verification"
    description = "Generate a deterministic synthetic DB and record generator phase time/heap/RSS."
    dependsOn("jvmTestClasses")
    classpath = tasks.named<Test>("jvmTest").get().classpath
    mainClass.set("io.github.kdroidfilter.seforimlibrary.otzariasqlite.GeneratorPipelineProbe")
    val books = providers.gradleProperty("probeBooks").orElse("12").get()
    val lines = providers.gradleProperty("probeLines").orElse("100").get()
    val probeRoot = rootProject.layout.buildDirectory.dir("generator-probe").get().asFile
    args(
        providers.gradleProperty("probeFixture").orElse("$probeRoot/fixture-$books-$lines").get(),
        providers.gradleProperty("probeOutput").orElse("$probeRoot/output-$books-$lines").get(),
        books, lines,
    )
    maxHeapSize = providers.gradleProperty("probeHeap").orElse("1g").get()
    providers.gradleProperty("generatorInputBufferMiB").orNull?.let {
        systemProperty("seforim.generator.inputBufferMiB", it)
    }
}

// The Otzaria import reads ForDB's title_acronyms.txt; forward the release build's pinned
// archive so it reads the same bytes as every ForDB post-process (see sefariasqlite).
tasks.matching { it.name == "generateLines" || it.name == "appendOtzariaLines" }
    .configureEach {
        this as JavaExec
        for (p in listOf("forDbArchive", "forDbSha256")) {
            if (project.hasProperty(p)) systemProperty(p, project.property(p) as String)
        }
    }

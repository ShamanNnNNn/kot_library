package org.example

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlin.system.measureTimeMillis

data class Book(
    val id: Int,
    val title: String,
    val author: String,
    val year: Int
)

class LibrarySimulator {
    private val bookDatabase = mapOf(
        1 to "Книга 1|Автор 1|1925|300",
        2 to "Книга 2|Автор 2|1960|250",
        3 to "Книга 3|Автор 3|1949|400"
    )

    suspend fun loadBook(id: Int): String? = withContext(Dispatchers.IO) {
        println("Загрузка $id из базы... [${Thread.currentThread().name}]")
        delay(500)
        bookDatabase[id]
    }

    suspend fun parseBook(raw: String, id: Int): Book? = withContext(Dispatchers.Default) {
        println("Обработка книги $id... [${Thread.currentThread().name}]")
        delay(300)

        try {
            val parts = raw.split("|")
            if (parts.size == 4) {
                Book(
                    id = id,
                    title = parts[0],
                    author = parts[1],
                    year = parts[2].toInt()
                )
            } else {
                println("Ошибка парсинга книги $id: неверный формат данных (полей: ${parts.size})")
                null
            }
        } catch (e: Exception) {
            println("Ошибка парсинга книги $id: ${e.message}")
            null
        }
    }

    suspend fun loadAllBooksSequential(): List<Book> = withContext(Dispatchers.IO) {
        val books = mutableListOf<Book>()

        for (id in bookDatabase.keys.sorted()) {
            val raw = loadBook(id)
            if (raw != null) {
                val book = parseBook(raw, id)
                book?.let {
                    books.add(it)
                    println("Книга ${it.id} загружена: ${it.title}")
                }
            }
        }
        books
    }

    suspend fun loadAllBooksParallel(): List<Book> = coroutineScope {
        val deferredBooks = bookDatabase.keys.map { id ->
            async {
                val raw = loadBook(id)
                if (raw != null) {
                    parseBook(raw, id)
                } else {
                    null
                }
            }
        }

        deferredBooks.awaitAll().filterNotNull()
    }

    suspend fun loadAllBooksStreaming(): List<Book> = coroutineScope {
        val channel = Channel<Book>()
        val books = mutableListOf<Book>()

        val jobs = bookDatabase.keys.map { id ->
            launch {
                val raw = loadBook(id)
                if (raw != null) {
                    val book = parseBook(raw, id)
                    book?.let {
                        channel.send(it)
                        println("${it.title}")
                    }
                }
            }
        }

        val collector = launch {
            for (book in channel) {
                books.add(book)
                println("${book.title} [${Thread.currentThread().name}]")
            }
        }

        jobs.forEach { it.join() }
        channel.close()
        collector.join()

        books.sortedBy { it.id }
    }
}

suspend fun main() {
    val simulator = LibrarySimulator()

    val sequentialTime = measureTimeMillis {
        val books = simulator.loadAllBooksSequential()
        println("\nРезультаты последовательной загрузки:")
        books.forEach { println("   - ${it.title} (${it.author}, ${it.year}г.)") }
    }
    println("-".repeat(50))

    val parallelTime = measureTimeMillis {
        val books = simulator.loadAllBooksParallel()
        println("\nРезультаты параллельной загрузки:")
        books.sortedBy { it.id }.forEach {
            println("   - ${it.title} (${it.author}, ${it.year}г.)")
        }
    }
    println("-".repeat(50))

    val streamingTime = measureTimeMillis {
        val books = simulator.loadAllBooksStreaming()
        println("\nРезультаты потоковой загрузки:")
        books.forEach {
            println("   - ${it.title} (${it.author}, ${it.year}г.)")
        }
    }
    println("-".repeat(50))

    demonstrateContextSwitching(simulator)

    println("Последовательная загрузка: ${sequentialTime}мс")
    println("Параллельная загрузка:     ${parallelTime}мс")
    println("Потоковая загрузка:        ${streamingTime}мс")

    val speedup1 = String.format("%.2f", sequentialTime.toDouble() / parallelTime)
    val speedup2 = String.format("%.2f", sequentialTime.toDouble() / streamingTime)
    println("\nУскорение параллельной загрузки: ${speedup1}x")
    println("Ускорение потоковой загрузки:    ${speedup2}x")
}

suspend fun demonstrateContextSwitching(simulator: LibrarySimulator) {
    coroutineScope {
        listOf(1, 2, 3).map { id ->
            async {
                val raw = withContext(Dispatchers.IO) {
                    println("[IO] Начало загрузки книги $id [${Thread.currentThread().name}]")
                    delay(300)
                    simulator.loadBook(id).also {
                        println("[IO] Данные книги $id получены")
                    }
                }

                raw?.let {
                    withContext(Dispatchers.Default) {
                        println("[Default] Начало обработки книги $id [${Thread.currentThread().name}]")
                        delay(200)
                        val book = simulator.parseBook(it, id)
                        println("Default] Книга $id обработана: ${book?.title}")
                        book
                    }
                }
            }
        }.awaitAll().filterNotNull()
    }
}
package org.apache.cassandra.easystress.workloads

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.PreparedStatement
import org.apache.cassandra.easystress.PartitionKey
import org.apache.cassandra.easystress.StressContext
import org.apache.cassandra.easystress.WorkloadParameter
import org.apache.cassandra.easystress.generators.Field
import org.apache.cassandra.easystress.generators.FieldGenerator
import org.apache.cassandra.easystress.generators.functions.Book

class RandomBookText : IStressWorkload{
    val table: String = "random_book_text"
    val minValueTextSize = 20
    val maxValueTextSize = 50

    lateinit var insert: PreparedStatement
    lateinit var select: PreparedStatement
    lateinit var delete: PreparedStatement

    @WorkloadParameter("Max rows per partition")
    var rows = 10000

    override fun prepare(session: CqlSession) {
        insert = session.prepare("INSERT INTO $table (key, value_text) VALUES (?, ?)")
        select = session.prepare("SELECT key, value_text FROM $table WHERE key = ?")
        delete = session.prepare("DELETE FROM $table WHERE key = ?")
    }

    override fun schema(): List<String> =
        listOf(
            """
                CREATE TABLE IF NOT EXISTS $table (
                    key text,
                    value_text text,
                    PRIMARY KEY (key)
                )
            """.trimIndent()
        )

    override fun getDefaultReadRate(): Double {
        return 0.toDouble()
    }

    override fun getRunner(context: StressContext): IStressRunner {
        val value = context.registry.getGenerator(table, "value_text")

        return object : IStressRunner {

            override fun getNextMutation(partitionKey: PartitionKey): Operation {
                val bound =
                    insert
                        .bind()
                        .setString(0, partitionKey.getText())
                        .setString(1, value.getText())

                return Operation.Mutation(bound)
            }

            override fun getNextSelect(partitionKey: PartitionKey): Operation {
                val bound = select.bind().setString(0, partitionKey.getText())
                return Operation.SelectStatement(bound)
            }

            override fun getNextDelete(partitionKey: PartitionKey): Operation {
                val bound = delete.bind().setString(0, partitionKey.getText())
                return Operation.Deletion(bound)
            }
        }
    }

    override fun getFieldGenerators(): Map<Field, FieldGenerator> =
        mapOf(Field(table, "value_text") to Book().apply {
            min = minValueTextSize
            max = maxValueTextSize
        })
}
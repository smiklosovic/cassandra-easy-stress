package org.apache.cassandra.easystress.server.tools

import com.beust.jcommander.Parameter
import com.datastax.oss.driver.api.core.CqlSession
import io.modelcontextprotocol.kotlin.sdk.CallToolRequest
import io.modelcontextprotocol.kotlin.sdk.CallToolResult
import io.modelcontextprotocol.kotlin.sdk.TextContent
import io.modelcontextprotocol.kotlin.sdk.Tool
import io.modelcontextprotocol.kotlin.sdk.server.RegisteredTool
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.nio.ByteBuffer
import java.util.*
import kotlin.reflect.KClass
import kotlin.reflect.full.memberProperties
import kotlin.reflect.jvm.javaField

@Serializable
data class CqlQueryRequest(
    @Parameter(required = true) val query: String,
    @Parameter val host: String = "localhost",
    @Parameter val port: Int = 9042,
    @Parameter val username: String = "cassandra",
    @Parameter val password: String = "cassandra",
    @Parameter val localDc: String = "datacenter1"
)

val CQLTool =
    RegisteredTool(
        tool =
            Tool(
                name = "execute_cql",
                title = "CQL Query Execution",
                description = "Execute arbitrary CQL query or statement",
                inputSchema = DataClassSchemaGenerator(CqlQueryRequest::class).generateToolInput(),
                outputSchema = null,
                annotations = null
            ),
        handler = ::handleCQLQuery,
    )

private suspend fun handleCQLQuery(request: CallToolRequest): CallToolResult =
    withContext(Dispatchers.IO) {

        fun convertToJsonElement(value: Any?): JsonElement {
            return when (value) {
                null -> JsonNull
                is String -> JsonPrimitive(value)
                is Number -> JsonPrimitive(value)
                is Boolean -> JsonPrimitive(value)
                is UUID -> JsonPrimitive(value.toString())
                is ByteBuffer -> JsonPrimitive(Base64.getEncoder().encodeToString(value.array()))
                is List<*> -> buildJsonArray {
                    value.forEach { add(convertToJsonElement(it)) }
                }
                is Set<*> -> buildJsonArray {
                    value.forEach { add(convertToJsonElement(it)) }
                }
                is Map<*, *> -> buildJsonObject {
                    value.forEach { (k, v) ->
                        put(k.toString(), convertToJsonElement(v))
                    }
                }
                else -> JsonPrimitive(value.toString())
            }
        }

        val request = Json.decodeFromJsonElement<CqlQueryRequest>(request.arguments)

        try {
            val session = CqlSession
                .builder()
                .addContactPoint(java.net.InetSocketAddress(request.host, request.port))
                .withAuthCredentials(request.username, request.password)
                .withLocalDatacenter(request.localDc)
                .build()

            val all = session.execute(request.query).all();

            val response = buildJsonObject {
                putJsonArray("rows") {
                    all.forEach { row ->
                        addJsonObject {
                            row.columnDefinitions.forEach { colDef ->
                                val columnName = colDef.name.toString()
                                val value = row.getObject(columnName)
                                put(columnName, convertToJsonElement(value))
                            }
                        }
                    }
                }
                put("count", JsonPrimitive(all.size))
            }


            session.close()

            CallToolResult(
                content = listOf(TextContent(
                    text = response.toString()
                ))
            )
        }
        catch (t: Throwable) {
            CallToolResult(
                content =
                    listOf(
                        TextContent(
                            text = "Error executing CQL statement: ${t.message}",
                        ),
                    ),
                isError = true,
            )
        }
    }

class DataClassSchemaGenerator(private val dataClass: KClass<CqlQueryRequest>) {
    fun generateToolInput(): Tool.Input {
        val required = mutableListOf<String>()
        val properties = buildJsonObject {
            dataClass.memberProperties.forEach { property ->
                property.javaField?.let { field ->
                    field.getAnnotation(Parameter::class.java)?.let { param ->

                        put(
                            property.name,
                            buildJsonObject {
                                put("type", mapTypeToJsonSchema(field.type))
                                put("description", param.description)
                            }
                        )

                        try {
                            property.getter.call(this)?.let {  defaultValue ->
                                put("default", defaultValue.toString())
                            }
                        } catch (e: Exception) {
                            // ignore if we can't get default value
                        }

                        if (param.required) {
                            required.add(property.name)
                        }
                    }
                }
            }
        }
        return Tool.Input(
            properties = properties,
            required = required
        )
    }

    private fun mapTypeToJsonSchema(type: Class<*>): String =
        when {
            type == String::class.java -> "string"
            type == Int::class.javaPrimitiveType || type == Integer::class.java -> "integer"
            type == Long::class.javaPrimitiveType || type == java.lang.Long::class.java -> "integer"
            type == Boolean::class.javaPrimitiveType || type == java.lang.Boolean::class.java -> "boolean"
            type == Double::class.javaPrimitiveType || type == java.lang.Double::class.java -> "number"
            type == Float::class.javaPrimitiveType || type == java.lang.Float::class.java -> "number"
            Map::class.java.isAssignableFrom(type) -> "object"
            List::class.java.isAssignableFrom(type) || Set::class.java.isAssignableFrom(type) -> "array"
            type.isArray -> "array"
            else -> "string"
        }
}
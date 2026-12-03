package com.clickhouse.benchmark.data;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * The POJO class of a table, made at run time with ASM: a public class with a no-argument constructor and,
 * for each column, a private field, a getter and a setter. Benchmarks that read or insert POJOs with client V2
 * use it, so that no class has to be written for a dataset.
 *
 * <pre>{@code
 * TableSchema schema = client.getTableSchema(table);
 * DataSetPojo pojo = DataSetPojo.of(schema);
 * client.register(pojo.type(), schema);
 * pojo.checkFilled(client, "SELECT * FROM " + table + " LIMIT 100", schema);
 * List<?> rows = client.queryAll("SELECT * FROM " + table, pojo.type(), schema);
 * }</pre>
 *
 * <p>The name of a getter is {@code get} and the name of the column with its first letter in upper case; a
 * setter has {@code set}. The default strategy of the client finds them by these names. Tables with the same
 * column names and types get the same class.</p>
 *
 * <p>For {@link #checkFilled} there is a second class, the probe class. It has the same fields, getters and
 * setters, and each of its setters also records that it was called. The row class has no such code, and the
 * probe class is not a subclass of it, so the check does not change the objects or the code of a benchmark.</p>
 */
public final class DataSetPojo {

    private static final Map<String, DataSetPojo> CLASSES = new ConcurrentHashMap<>();

    private static final AtomicInteger COUNTER = new AtomicInteger();

    // The field of the probe class that records the calls of its setters. A column cannot have this name.
    private static final String PROBE_CALLS = "$calls";

    private final Class<?> type;
    private final Class<?> probe;
    private final String[] columns;
    private final MethodHandle probeConstructor;
    private final MethodHandle probeCalls;

    private DataSetPojo(Class<?> type, Class<?> probe, String[] columns) throws ReflectiveOperationException {
        this.type = type;
        this.probe = probe;
        this.columns = columns;
        final MethodHandles.Lookup lookup = MethodHandles.publicLookup();
        this.probeConstructor = lookup.findConstructor(probe, MethodType.methodType(void.class));
        this.probeCalls = lookup.findGetter(probe, PROBE_CALLS, boolean[].class);
    }

    /**
     * Returns the POJO class of a table. Makes the class at the first call for these columns.
     *
     * @param schema schema of the table
     * @return POJO class of the table
     * @throws IllegalArgumentException when a column has a name or a type that this class cannot make a property for
     */
    public static DataSetPojo of(TableSchema schema) {
        final List<ClickHouseColumn> schemaColumns = schema.getColumns();
        final StringBuilder key = new StringBuilder();
        for (ClickHouseColumn column : schemaColumns) {
            key.append(column.getColumnName()).append(' ').append(column.getOriginalTypeName()).append('\n');
        }
        return CLASSES.computeIfAbsent(key.toString(), k -> make(schemaColumns));
    }

    /**
     * Returns the generated class. Give it to {@code Client.register} and to {@code Client.queryAll}.
     *
     * @return generated class
     */
    public Class<?> type() {
        return type;
    }

    /**
     * Returns the Java type of the property of a column: a primitive type for a number that is not nullable.
     *
     * @param column column of a table
     * @return type of the property
     * @throws IllegalArgumentException when this class has no property type for the type of the column
     */
    public static Class<?> propertyTypeOf(ClickHouseColumn column) {
        final Class<?> propertyType;
        switch (column.getDataType()) {
            case Bool: propertyType = boolean.class; break;
            case Int8: propertyType = byte.class; break;
            case Int16:
            case UInt8: propertyType = short.class; break;
            case Int32:
            case UInt16: propertyType = int.class; break;
            case Int64:
            case UInt32: propertyType = long.class; break;
            case UInt64: propertyType = BigInteger.class; break;
            case Float32: propertyType = float.class; break;
            case Float64: propertyType = double.class; break;
            case Decimal:
            case Decimal32:
            case Decimal64:
            case Decimal128:
            case Decimal256: propertyType = BigDecimal.class; break;
            case String:
            case FixedString: propertyType = String.class; break;
            case UUID: propertyType = UUID.class; break;
            case Date:
            case Date32: propertyType = LocalDate.class; break;
            case DateTime:
            case DateTime32:
            case DateTime64: propertyType = ZonedDateTime.class; break;
            default:
                throw new IllegalArgumentException("DataSetPojo has no property type for column "
                        + column.getColumnName() + " " + column.getOriginalTypeName());
        }
        return column.isNullable() ? boxed(propertyType) : propertyType;
    }

    /**
     * Proves that the client calls the setter of every column. Reads the rows of a query into objects of the
     * probe class and looks at the calls that their setters recorded. The values are not used: a {@code NULL},
     * a zero and a {@code false} are values of a column like all others. The client only logs a column that
     * has no setter, so without this proof a benchmark could read less than it says.
     *
     * <p>The client finds a setter by its name, and the probe class has the names of the row class. The rows
     * of the probe class come from an allocator, so the client does not make them with reflection as it makes
     * the rows of a benchmark.</p>
     *
     * @param client client that reads the rows; this method registers the probe class in it
     * @param query  query that returns some rows of the table; a few rows are enough
     * @param schema schema of the table
     * @throws IllegalStateException when the query returns no row, or when the client did not call a setter
     */
    public void checkFilled(Client client, String query, TableSchema schema) {
        client.register(probe, schema);
        final List<?> rows = read(client, query, probe, schema, this::newProbe);
        if (rows.isEmpty()) {
            throw new IllegalStateException("No rows to check");
        }
        try {
            for (Object row : rows) {
                final boolean[] calls = (boolean[]) probeCalls.invoke(row);
                for (int i = 0; i < columns.length; i++) {
                    if (!calls[i]) {
                        throw new IllegalStateException("The client did not call the setter of column " + columns[i]);
                    }
                }
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("Cannot read a row of " + probe.getName(), e);
        }
    }

    private Object newProbe() {
        try {
            return probeConstructor.invoke();
        } catch (RuntimeException e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("Cannot make a row of " + probe.getName(), e);
        }
    }

    // The probe class is a Class<?>, so the type of its rows has no name here.
    @SuppressWarnings("unchecked")
    private static <T> List<T> read(Client client, String query, Class<T> rowType, TableSchema schema,
                                    Supplier<?> allocator) {
        return client.queryAll(query, rowType, schema, (Supplier<T>) allocator);
    }

    private static DataSetPojo make(List<ClickHouseColumn> schemaColumns) {
        final String[] columns = new String[schemaColumns.size()];
        final Class<?>[] propertyTypes = new Class<?>[columns.length];
        final Set<String> properties = new HashSet<>();
        for (int i = 0; i < columns.length; i++) {
            final ClickHouseColumn column = schemaColumns.get(i);
            columns[i] = column.getColumnName();
            propertyTypes[i] = propertyTypeOf(column);
            // The client compares the names without "_" and without the case of the letters.
            final String property = columns[i].replace("_", "").toLowerCase(Locale.ROOT);
            if (!columns[i].matches("[A-Za-z][A-Za-z0-9_]*") || property.equals("class") || !properties.add(property)) {
                throw new IllegalArgumentException("DataSetPojo cannot make a property for column " + columns[i]);
            }
        }
        final String name = DataSetPojo.class.getPackage().getName() + ".GeneratedRow" + COUNTER.incrementAndGet();
        final String probeName = name + "Probe";
        final Loader loader = new Loader(DataSetPojo.class.getClassLoader());
        try {
            final Class<?> type = loader.define(name,
                    generate(name.replace('.', '/'), columns, propertyTypes, false));
            final Class<?> probe = loader.define(probeName,
                    generate(probeName.replace('.', '/'), columns, propertyTypes, true));
            return new DataSetPojo(type, probe, columns);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot make the class " + name, e);
        }
    }

    // Makes the row class, or the probe class: the same class with a record of the calls of its setters.
    private static byte[] generate(String internalName, String[] columns, Class<?>[] propertyTypes, boolean probe) {
        final ClassWriter writer = new ClassWriter(ClassWriter.COMPUTE_MAXS);
        writer.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER, internalName, null, "java/lang/Object",
                null);
        if (probe) {
            writer.visitField(Opcodes.ACC_PUBLIC | Opcodes.ACC_FINAL, PROBE_CALLS, "[Z", null, null).visitEnd();
        }

        final MethodVisitor init = writer.visitMethod(Opcodes.ACC_PUBLIC, "<init>", "()V", null, null);
        init.visitCode();
        init.visitVarInsn(Opcodes.ALOAD, 0);
        init.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/lang/Object", "<init>", "()V", false);
        if (probe) {
            // this.$calls = new boolean[columns.length]
            init.visitVarInsn(Opcodes.ALOAD, 0);
            init.visitLdcInsn(columns.length);
            init.visitIntInsn(Opcodes.NEWARRAY, Opcodes.T_BOOLEAN);
            init.visitFieldInsn(Opcodes.PUTFIELD, internalName, PROBE_CALLS, "[Z");
        }
        init.visitInsn(Opcodes.RETURN);
        init.visitMaxs(0, 0);
        init.visitEnd();

        for (int i = 0; i < columns.length; i++) {
            final String field = columns[i];
            final Type propertyType = Type.getType(propertyTypes[i]);
            writer.visitField(Opcodes.ACC_PRIVATE, field, propertyType.getDescriptor(), null, null).visitEnd();

            final MethodVisitor getter = writer.visitMethod(Opcodes.ACC_PUBLIC, "get" + capitalize(field),
                    Type.getMethodDescriptor(propertyType), null, null);
            getter.visitCode();
            getter.visitVarInsn(Opcodes.ALOAD, 0);
            getter.visitFieldInsn(Opcodes.GETFIELD, internalName, field, propertyType.getDescriptor());
            getter.visitInsn(propertyType.getOpcode(Opcodes.IRETURN));
            getter.visitMaxs(0, 0);
            getter.visitEnd();

            final MethodVisitor setter = writer.visitMethod(Opcodes.ACC_PUBLIC, "set" + capitalize(field),
                    Type.getMethodDescriptor(Type.VOID_TYPE, propertyType), null, null);
            setter.visitCode();
            if (probe) {
                // this.$calls[i] = true
                setter.visitVarInsn(Opcodes.ALOAD, 0);
                setter.visitFieldInsn(Opcodes.GETFIELD, internalName, PROBE_CALLS, "[Z");
                setter.visitLdcInsn(i);
                setter.visitInsn(Opcodes.ICONST_1);
                setter.visitInsn(Opcodes.BASTORE);
            }
            setter.visitVarInsn(Opcodes.ALOAD, 0);
            setter.visitVarInsn(propertyType.getOpcode(Opcodes.ILOAD), 1);
            setter.visitFieldInsn(Opcodes.PUTFIELD, internalName, field, propertyType.getDescriptor());
            setter.visitInsn(Opcodes.RETURN);
            setter.visitMaxs(0, 0);
            setter.visitEnd();
        }
        writer.visitEnd();
        return writer.toByteArray();
    }

    private static Class<?> boxed(Class<?> type) {
        if (!type.isPrimitive()) {
            return type;
        }
        return MethodType.methodType(type).wrap().returnType();
    }

    private static String capitalize(String name) {
        return Character.toUpperCase(name.charAt(0)) + name.substring(1);
    }

    private static final class Loader extends ClassLoader {
        Loader(ClassLoader parent) {
            super(parent);
        }

        Class<?> define(String name, byte[] code) {
            return defineClass(name, code, 0, code.length);
        }
    }
}

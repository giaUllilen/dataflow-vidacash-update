package org.interseguro.beam;

import com.google.api.services.bigquery.model.TableRow;
import com.google.common.collect.ImmutableMap;
import org.apache.beam.runners.dataflow.DataflowRunner;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowJsonCoder;
import org.apache.beam.sdk.io.jdbc.JdbcIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.http.util.TextUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.sql.PreparedStatement;
import java.util.Map;

public class VidacashApplicationGcp {
    private static final Logger LOG = LoggerFactory.getLogger(VidacashApplicationGcp.class);

    static final Map<String, Integer> estadosPoliza = ImmutableMap.<String, Integer>builder()
            .put("NO_COMPLETADO", 0)
            .put("VENDIDO", 1)
            .put("PENDIENTE", 2)
            .put("VIGENTE", 3)
            .put("CANCELADA", 4)
            .put("TERMINADO", 5)
            .put("ANULADO", 6)
            .put("CADUCADA", 7)
            .build();

    public static void main(String[] args) {
//        ConfigHandler handler = ConfigHandler.getInstance();
//        Config config = handler.getConfig();
//        System.out.println("ADMIN: " + config.getAdminUser());
//        System.out.println("PASSWD: " + config.getAdminPassword());
//        config.setAdminPassword("123456789");
        String env = "local";

        if (env.equals("local")) {
            VidacashApplicationOptions options =
                    PipelineOptionsFactory.fromArgs(args).withValidation().as(VidacashApplicationOptions.class);

            options.setTempLocation("gs://dataflow-vida/is-dataflow-vidacash-update/temp/");
            GcpOptions gcpOptions = options.as(GcpOptions.class);
            gcpOptions.setProject("interseguro-vida");
            Pipeline p = Pipeline.create(options);
            runPipeline(options);
        } else {
            DataflowPipelineOptions options = PipelineOptionsFactory.as(DataflowPipelineOptions.class);
            options.setJobName("job-vidacash-update");

            LOG.debug("Classpath elements: {}", options.getFilesToStage());

            options.setProject("interseguro-vida");
            options.setRegion("us-east4");
            options.setStagingLocation("gs://dataflow-vida/is-dataflow-vidacash-update/staging/");
            options.setTempLocation("gs://dataflow-vida/is-dataflow-vidacash-update/temp/");
            options.setGcpTempLocation("gs://dataflow-vida/is-dataflow-vidacash-update/temp_gcp/");
            //options.setTemplateLocation("gs://dataflow-vida/is-dataflow-vidacash-update/templates"); // Crear plantilla para CANALIZACION (BATCH IN DATAFLOW)
            options.setSubnetwork("https://www.googleapis.com/compute/v1/projects/interseguro-vida/regions/us-east4/subnetworks/subred-vpc-vida");
            options.setBigQueryProject("interseguro-data");
            options.setServiceAccount("dataflow-service@interseguro-vida.iam.gserviceaccount.com");

            // Colocar solo para crear el template
            //options.setTemplateLocation("gs://dataflow-vida/is-dataflow-vidacash-update/template.json");

            options.setRunner(DataflowRunner.class);

            Pipeline p = Pipeline.create(options);
            runPipeline(options);
        }
    }

    public interface VidacashApplicationOptions extends PipelineOptions {
//        @Description("Path of the file to write to")
//        @Validation.Required
//        String getOutput();
//
//        void setOutput(String value);
    }

    static void runPipeline(PipelineOptions options) {
        String driverClassName = "org.postgresql.Driver";

//        Pejerrey configuración
//        String conUrl = "jdbc:postgresql://35.199.21.154:5432/dbDataflow";
//        String conUrl = "jdbc:postgresql://google/dbDataflow?cloudSqlInstance=dataflowactual:us-east4:instancia-sql-postgresql-13&socketFactory=com.google.cloud.sql.postgres.SocketFactory&user=postgres&password=instSqlPostgreSQL2021&useSSL=false";

//        Desarrollo en Local (ip Publica)
        String conUrl = "jdbc:postgresql://35.245.129.169:30032/vidacash-db-dev";
        String userName = "postgres";
        String password = "Vida2019$.";

//        Desarrollo en Dataflow (ip Privada)
//        String conUrl = "jdbc:postgresql://10.129.5.41:30032/vidacash-db-dev";
//        String userName = "postgres";
//        String password = "Vida2019$.";

//        Produccion en Dataflow (ip Privada)
//        String conUrl = "jdbc:postgresql://10.127.49.2:5432/vidacash-db";
//        String userName = "postgres";
//        String password = "c45Hprd.V1D4$";

        Pipeline p = Pipeline.create(options);

        PCollection<TableRow> bigQueryData =
                p.apply("Bigquery: Read Polizas Vidacash",
                                BigQueryIO
                                        .readTableRows()
                                        .withoutValidation()
                                        .fromQuery(
                                                "SELECT NUMERO_POLIZA, ESTADO " +
                                                        " FROM interseguro-data.goldenrecord_data.POLIZA POL" +
                                                        " WHERE POL.ID_GRUPO_PRODUCTO IN('01') " +
                                                        " AND POL.ID_PRODUCTO IN('VIDACASH','77969', '77949') " +
                                                " AND (ESTADO = 'ANULADO' OR ESTADO = 'CADUCADA' OR ESTADO = 'CANCELADA' OR ESTADO = 'TERMINADO') " +
                                                //" AND POL.NUMERO_POLIZA IN  ('07800005473')" +
                                                //" LIMIT 100 " +
                                                ";"
                                        )
                                        .usingStandardSql())
                        .apply("Bigquery: Write in Log", ParDo.of(new BigqueryWriteLog()));


        PCollection<TableRow> postgresData = p
                .apply("LeerPostgreSQL", JdbcIO.<TableRow>read()
                        .withDataSourceConfiguration(
                                JdbcIO.DataSourceConfiguration
                                        .create(driverClassName, conUrl)
                                        .withUsername(userName)
                                        .withPassword(password))
                        .withQuery("select numero_poliza, estado " +
                                " from poliza " +
                                //" where numero_poliza in () " +
                                " where estado in (3) " +
                                ";")
                        .withCoder(TableRowJsonCoder.of())
                        .withRowMapper((JdbcIO.RowMapper<TableRow>) resultSet -> {
                            TableRow result = new TableRow();
                            result.set("numero_poliza", resultSet.getString("numero_poliza"));
                            result.set("estado", resultSet.getString("estado"));
                            LOG.info("LEER_POSTGRESQL - MAPROW - RESULSET: ["
                                    + "numero_poliza: " + result.get("numero_poliza").toString()
                                    + " - estado: " + result.get("estado")
                                    + "]");
                            LOG.info("LEER_POSTGRESQL - MAPROW - FIN");
                            return result;
                        })
                );

        PCollection<KV<String, TableRow>> polizaPostgres = postgresData
                .apply("Filter Vigentes Postgres", Filter.by(new PostgresFilterVigentes()))
                .apply("Convert to Key Poliza", WithKeys.of(new SerializableFunction<TableRow, String>() {
                    @Override
                    public String apply(TableRow s) {
                        LOG.info("KEY POSGRESQL: " + s.get("numero_poliza").toString());
                        return s.get("numero_poliza").toString();
                    }
                }));

        final TupleTag<TableRow> bigqueryTag = new TupleTag<>();
        final TupleTag<TableRow> postgresTag = new TupleTag<>();

        PCollection<KV<String, TableRow>> polizaBig = bigQueryData
                .apply("Filter Anulados", Filter.by(new BigqueryFilterAnulados()))
                .apply("Convert to key Poliza", WithKeys.of(new SerializableFunction<TableRow, String>() {
                    @Override
                    public String apply(TableRow input) {
                        LOG.info("KEY BIGQUERY: " + input.get("NUMERO_POLIZA").toString());
                        return input.get("NUMERO_POLIZA").toString();
                    }
                }));

        PCollection<KV<String, CoGbkResult>> results =
                KeyedPCollectionTuple.of(bigqueryTag, polizaBig)
                        .and(postgresTag, polizaPostgres)
                        .apply(CoGroupByKey.create());

        PCollection<TableRow> joinData = results
                .apply("ReadJoin", ParDo.of(
                        new DoFn<KV<String, CoGbkResult>, TableRow>() {
                            @ProcessElement
                            public void processElement(ProcessContext c) {
                                KV<String, CoGbkResult> e = c.element();
                                String name = e.getKey();
                                Iterable<TableRow> bigIter = e.getValue().getAll(bigqueryTag);
                                Iterable<TableRow> postgresIter = e.getValue().getAll(postgresTag);

                                for (TableRow tr : bigIter) {
                                    LOG.info("TR bigIter" + tr.toString());
                                    TableRow out = tr.clone();
                                    if (postgresIter.iterator().hasNext()) {
                                        for (TableRow tr1 : postgresIter) {
                                            out.putAll(tr1);
                                            c.output(out);
                                        }
                                    }
                                }
                            }
                        }))
                .apply("TransformarEstadoPoliza", ParDo.of(new DoFn<TableRow, TableRow>() {
                    @ProcessElement
                    public void processElement(@Element TableRow c, OutputReceiver<TableRow> out) {
                        LOG.info("FINAL CAMPOS: [NUMERO_POLIZA: " + c.get("NUMERO_POLIZA") + " - ESTADO: " + c.get("ESTADO") + "]");

                        String estadoPoliza = c.get("ESTADO").toString().toUpperCase();

                        if (estadosPoliza.get(estadoPoliza) != null) {
                            TableRow newTableData = new TableRow();
                            newTableData.set("NUMERO_POLIZA", c.get("NUMERO_POLIZA").toString());
                            newTableData.set("ESTADO", estadosPoliza.get(estadoPoliza)); //BIGQUERY
                            newTableData.set("estado", c.get("estado"));                 //POSTGRESQL

                            LOG.info("NuevaData: NUMERO_POLIZA: " + newTableData.get("NUMERO_POLIZA") + " - ESTADO: " + newTableData.get("ESTADO") + " - estado: " + newTableData.get("estado"));
                            out.output(newTableData);
                        }
                    }
                }));

        joinData.apply("Esperando final voidInsertHistory", Wait.on(joinData))
                .apply("ActualizarEstados", JdbcIO.<TableRow>write()
                        .withDataSourceConfiguration(
                                JdbcIO.DataSourceConfiguration
                                        .create(driverClassName, conUrl)
                                        .withUsername(userName)
                                        .withPassword(password))
                        .withStatement("UPDATE public.poliza SET estado = ? WHERE numero_poliza = ?")
                        .withPreparedStatementSetter(new JdbcIO.PreparedStatementSetter<TableRow>() {
                            @Override
                            public void setParameters(TableRow element, PreparedStatement query) throws Exception {
                                query.setInt(1, (Integer) element.get("ESTADO"));
                                query.setString(2, (String) element.get("NUMERO_POLIZA"));

                                LOG.info("ACTUALIZAR_CAMPOS - PARÁMETROS - Query: " + query + " -- " + element.get("estado"));
                            }
                        })
                );

        joinData
                .apply("Esperando final joinData", Wait.on(joinData))
                .apply("InsertarHistory", JdbcIO.<TableRow>write()
                        .withDataSourceConfiguration(
                                JdbcIO.DataSourceConfiguration
                                        .create(driverClassName, conUrl)
                                        .withUsername(userName)
                                        .withPassword(password)).withResults()
                        .withStatement("INSERT INTO public.poliza_historico (numero_poliza,estado_anterior,estado_nuevo) VALUES(?,?,?)")
                        .withPreparedStatementSetter((JdbcIO.PreparedStatementSetter<TableRow>) (element, query) -> {
                            LOG.info("INSERTAR_CAMPOS - PARÁMETROS - Query: " + element.get("ESTADO"));
                            query.setString(1, (String) element.get("NUMERO_POLIZA"));
                            query.setInt(2, Integer.parseInt((String) element.get("estado")));
                            query.setInt(3, Integer.parseInt(element.get("ESTADO").toString()));

                            LOG.info("INSERTAR_CAMPOS - PARÁMETROS - Query: " + query);
                        }));

        p.run().waitUntilFinish();
    }

    static class BigqueryWriteLog extends DoFn<TableRow, TableRow> {
        @ProcessElement
        public void processElement(@Element TableRow c, OutputReceiver<TableRow> out) {
            LOG.info("CAMPOS: [NUMERO_POLIZA: " + c.get("NUMERO_POLIZA") + " - ESTADO: " + c.get("ESTADO").toString() + "]");

            TableRow newTableData = new TableRow();
            newTableData.set("NUMERO_POLIZA", c.get("NUMERO_POLIZA").toString());
            newTableData.set("ESTADO", c.get("ESTADO").toString().toUpperCase());

            LOG.info(newTableData.get("ESTADO").toString());
            out.output(newTableData);
        }
    }

    static class BigqueryFilterAnulados implements SerializableFunction<TableRow, Boolean> {
        @Override
        public Boolean apply(TableRow element) {
            return element.get("ESTADO").equals("ANULADO") ||
                    element.get("ESTADO").equals("CADUCADA") ||
                    element.get("ESTADO").equals("CANCELADA") ||
                    element.get("ESTADO").equals("TERMINADO");
        }
    }

    static class PostgresFilterVigentes implements SerializableFunction<TableRow, Boolean> {
        @Override
        public Boolean apply(TableRow element) {
            return element.get("estado").equals("3");
        }
    }
}
package org.interseguro.beam;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import org.apache.beam.runners.dataflow.DataflowRunner;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import com.google.api.services.bigquery.model.TableRow;
import org.apache.beam.sdk.io.jdbc.JdbcIO;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.sql.PreparedStatement;
import java.util.Arrays;
import java.util.List;

public class VidacashApplication {
    private static final Logger LOG = LoggerFactory.getLogger(VidacashApplication.class);

    public interface VidacashApplicationOptions extends PipelineOptions {
//        @Description("Path of the file to write to")
//        @Validation.Required
//        String getOutput();
//
//        void setOutput(String value);
    }

    static void runVidacashApplication(VidacashApplicationOptions options) {

        String driverClassName = "org.postgresql.Driver";
        String conUrl = "jdbc:postgresql://35.199.21.154:5432/dbDataflow";

        Pipeline p = Pipeline.create(options);

        PCollection<TableRow> bigQueryData = p
                .apply(
                        BigQueryIO
                                .readTableRows()
                                .withoutValidation()
                                .fromQuery("SELECT trip_id,subscriber_type,start_station_name,end_station_name " +
                                        "FROM bigquery-public-data.san_francisco_bikeshare.bikeshare_trips " +
                                        "WHERE subscriber_type = 'Customer' LIMIT 10")
                                .usingStandardSql());

        bigQueryData.apply("ReadBigquery", ParDo.of(new DoFn<TableRow, TableRow>() {
            @ProcessElement
            public void processElement(ProcessContext c, OutputReceiver<TableRow> out) {
                LOG.info("CAMPOS: ["
                        + "trip_id: " + c.element().get("trip_id").toString()
                        + " - subscriber_type: " + c.element().get("subscriber_type").toString()
                        + " - start_station_name: " + c.element().get("start_station_name").toString()
                        + " - end_station_name: " + c.element().get("end_station_name").toString()
                        + "]");
                TableRow newTableData = new TableRow();
                newTableData.set("trip_id", c.element().get("trip_id").toString());
                newTableData.set("subscriber_type", c.element().get("subscriber_type").toString().toUpperCase());
                newTableData.set("start_station_name", c.element().get("start_station_name").toString());
                newTableData.set("end_station_name", c.element().get("end_station_name").toString());

                LOG.info(newTableData.get("subscriber_type").toString());
                out.output(newTableData);
            }
        })).apply(JdbcIO.<TableRow>write()
                .withDataSourceConfiguration(
                        JdbcIO.DataSourceConfiguration.create(driverClassName,conUrl).withUsername("postgres").withPassword("instSqlPostgreSQL2021")
                )
                .withStatement("INSERT INTO public.trips (trip_id,subscriber_type,start_station_name,end_station_name) VALUES(?,?,?,?)")
                //.withPreparedStatementSetter(new BikeTripStatementSetter()));
                .withPreparedStatementSetter(new JdbcIO.PreparedStatementSetter<TableRow>() {
                    @Override
                    public void setParameters(TableRow element, PreparedStatement query) throws Exception {
                        LOG.info("HOLA INSERT");
                        LOG.info((String)element.get("subscriber_type"));
                        query.setString(1, (String)element.get("trip_id"));
                        query.setString(2, (String)element.get("subscriber_type"));
                        query.setString(3, (String)element.get("start_station_name"));
                        query.setString(4, (String)element.get("end_station_name"));
                    }
                }));

        p.run().waitUntilFinish();
    }

    static void runDataflowPipeline(DataflowPipelineOptions options) {

        String driverClassName = "org.postgresql.Driver";
        String conUrl = "jdbc:postgresql://35.199.21.154:5432/dbDataflow";

        Pipeline p = Pipeline.create(options);

        PCollection<TableRow> bigQueryData = p
                .apply(
                        BigQueryIO
                                .readTableRows()
                                .withoutValidation()
                                .fromQuery("SELECT trip_id,subscriber_type,start_station_name,end_station_name " +
                                        "FROM bigquery-public-data.san_francisco_bikeshare.bikeshare_trips " +
                                        "WHERE subscriber_type = 'Customer' LIMIT 10")
                                .usingStandardSql());

        bigQueryData.apply("ReadBigquery", ParDo.of(new DoFn<TableRow, TableRow>() {
            @ProcessElement
            public void processElement(ProcessContext c, OutputReceiver<TableRow> out) {
                LOG.info("CAMPOS: ["
                        + "trip_id: " + c.element().get("trip_id").toString()
                        + " - subscriber_type: " + c.element().get("subscriber_type").toString()
                        + " - start_station_name: " + c.element().get("start_station_name").toString()
                        + " - end_station_name: " + c.element().get("end_station_name").toString()
                        + "]");
                TableRow newTableData = new TableRow();
                newTableData.set("trip_id", c.element().get("trip_id").toString());
                newTableData.set("subscriber_type", c.element().get("subscriber_type").toString().toUpperCase());
                newTableData.set("start_station_name", c.element().get("start_station_name").toString());
                newTableData.set("end_station_name", c.element().get("end_station_name").toString());

                LOG.info(newTableData.get("subscriber_type").toString());
                out.output(newTableData);
            }
        })).apply(JdbcIO.<TableRow>write()
                .withDataSourceConfiguration(
                        JdbcIO.DataSourceConfiguration.create(driverClassName,conUrl).withUsername("postgres").withPassword("instSqlPostgreSQL2021")
                )
                .withStatement("INSERT INTO public.trips (trip_id,subscriber_type,start_station_name,end_station_name) VALUES(?,?,?,?)")
                //.withPreparedStatementSetter(new BikeTripStatementSetter()));
                .withPreparedStatementSetter(new JdbcIO.PreparedStatementSetter<TableRow>() {
                    @Override
                    public void setParameters(TableRow element, PreparedStatement query) throws Exception {
                        LOG.info("HOLA INSERT");
                        LOG.info((String)element.get("subscriber_type"));
                        query.setString(1, (String)element.get("trip_id"));
                        query.setString(2, (String)element.get("subscriber_type"));
                        query.setString(3, (String)element.get("start_station_name"));
                        query.setString(4, (String)element.get("end_station_name"));
                    }
                }));

        p.run().waitUntilFinish();
    }

    static void runPipeline(Pipeline p) {

        String driverClassName = "org.postgresql.Driver";
        //String conUrl = "jdbc:postgresql://35.199.21.154:5432/dbDataflow";
        String conUrl = "jdbc:postgresql://google/dbDataflow?cloudSqlInstance=dataflowactual:us-east4:instancia-sql-postgresql-13&socketFactory=com.google.cloud.sql.postgres.SocketFactory&user=postgres&password=instSqlPostgreSQL2021&useSSL=false";

        //Pipeline p = Pipeline.create(options);

        PCollection<TableRow> bigQueryData = p
                .apply(
                        BigQueryIO
                                .readTableRows()
                                .withoutValidation()
                                .fromQuery("SELECT trip_id,subscriber_type,start_station_name,end_station_name " +
                                        "FROM bigquery-public-data.san_francisco_bikeshare.bikeshare_trips " +
                                        "WHERE subscriber_type = 'Customer' LIMIT 10")
                                .usingStandardSql());

        bigQueryData.apply("ReadBigquery", ParDo.of(new DoFn<TableRow, TableRow>() {
            @ProcessElement
            public void processElement(ProcessContext c, OutputReceiver<TableRow> out) {
                LOG.info("CAMPOS: ["
                        + "trip_id: " + c.element().get("trip_id").toString()
                        + " - subscriber_type: " + c.element().get("subscriber_type").toString()
                        + " - start_station_name: " + c.element().get("start_station_name").toString()
                        + " - end_station_name: " + c.element().get("end_station_name").toString()
                        + "]");
                TableRow newTableData = new TableRow();
                newTableData.set("trip_id", c.element().get("trip_id").toString());
                newTableData.set("subscriber_type", c.element().get("subscriber_type").toString().toUpperCase());
                newTableData.set("start_station_name", c.element().get("start_station_name").toString());
                newTableData.set("end_station_name", c.element().get("end_station_name").toString());

                LOG.info(newTableData.get("subscriber_type").toString());
                out.output(newTableData);
            }
        })).apply(JdbcIO.<TableRow>write()
                .withDataSourceConfiguration(
                        JdbcIO.DataSourceConfiguration.create(driverClassName,conUrl).withUsername("postgres").withPassword("instSqlPostgreSQL2021")
                )
                .withStatement("INSERT INTO public.trips (trip_id,subscriber_type,start_station_name,end_station_name) VALUES(?,?,?,?)")
                //.withPreparedStatementSetter(new BikeTripStatementSetter()));
                .withPreparedStatementSetter(new JdbcIO.PreparedStatementSetter<TableRow>() {
                    @Override
                    public void setParameters(TableRow element, PreparedStatement query) throws Exception {
                        LOG.info("HOLA INSERT");
                        LOG.info((String)element.get("subscriber_type"));
                        query.setString(1, (String)element.get("trip_id"));
                        query.setString(2, (String)element.get("subscriber_type"));
                        query.setString(3, (String)element.get("start_station_name"));
                        query.setString(4, (String)element.get("end_station_name"));
                    }
                }));

        p.run().waitUntilFinish();
    }

    public static void main(String[] args) {
        String env = "locals";

        if (env.equals("local")) {
            VidacashApplicationOptions options =
                    PipelineOptionsFactory.fromArgs(args).withValidation().as(VidacashApplicationOptions.class);

            options.setTempLocation("gs://bucket_dataflow_actual");
            GcpOptions gcpOptions = options.as(GcpOptions.class);
            gcpOptions.setProject("dataflowactual");
            Pipeline p = Pipeline.create(options);
            runPipeline(p);
        } else {
            DataflowPipelineOptions options = PipelineOptionsFactory.as(DataflowPipelineOptions.class);
            options.setJobName("job-vidavash-update-2");

//            options.setProject("interseguro-vida");
//            options.setStagingLocation("gs://example-dataflow-stage-vida/staging/");
//            options.setGcpTempLocation("gs://example-dataflow-stage-vida/temp/");

            options.setProject("dataflowactual");
            options.setStagingLocation("gs://bucket_dataflow_actual/staging");
            options.setGcpTempLocation("gs://bucket_dataflow_actual/temp");

            options.setTempLocation("gs://bucket_dataflow_actual");
            options.setRunner(DataflowRunner.class);
            options.setRegion("us-east4");
            //-----options.setGcpCredential(new TestCredential());

            Pipeline p = Pipeline.create(options);
            runPipeline(p);
        }
        /* LOCAL */
//        VidacashApplicationOptions options =
//                PipelineOptionsFactory.fromArgs(args).withValidation().as(VidacashApplicationOptions.class);
//
//        options.setTempLocation("gs://bucket_dataflow_actual");
//        GcpOptions gcpOptions = options.as(GcpOptions.class);
//        gcpOptions.setProject("dataflowactual");
//        runVidacashApplication(options);


        /* GCP */
//        DataflowPipelineOptions optionsDataflow = PipelineOptionsFactory.as(DataflowPipelineOptions.class);
//        optionsDataflow.setJobName("jobdataflowbiketrip");
//        //-----options.setGcpCredential(new TestCredential());
//        optionsDataflow.setProject("dataflowactual"); //my-project-id
//        optionsDataflow.setStagingLocation("gs://bucket_dataflow_actual/staging");
//        optionsDataflow.setTempLocation("gs://bucket_dataflow_actual");
//        optionsDataflow.setGcpTempLocation("gs://bucket_dataflow_actual/temp");
//        optionsDataflow.setRunner(DataflowRunner.class);
//        optionsDataflow.setRegion("us-east4");
//        runDataflowPipeline(optionsDataflow);
    }

    static class TransformUpperCase extends DoFn<String, String> {
        @ProcessElement
        public void processElement(@Element String word, OutputReceiver<String> out) {
            // Use OutputReceiver.output to emit the output element.
            out.output(word.toUpperCase());
        }
    }
}

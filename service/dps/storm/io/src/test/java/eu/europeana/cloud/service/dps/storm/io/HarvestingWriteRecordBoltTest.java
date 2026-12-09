package eu.europeana.cloud.service.dps.storm.io;

import eu.europeana.cloud.client.uis.rest.CloudException;
import eu.europeana.cloud.client.uis.rest.UISClient;
import eu.europeana.cloud.common.model.CloudId;
import eu.europeana.cloud.common.model.DataSet;
import eu.europeana.cloud.common.properties.CassandraProperties;
import eu.europeana.cloud.common.response.ErrorInfo;
import eu.europeana.cloud.mcs.driver.RecordServiceClient;
import eu.europeana.cloud.mcs.driver.exception.DriverException;
import eu.europeana.cloud.service.commons.utils.RetryableMethodExecutor;
import eu.europeana.cloud.service.dps.OAIPMHHarvestingDetails;
import eu.europeana.cloud.service.dps.PluginParameterKeys;
import eu.europeana.cloud.service.dps.storm.AbstractDpsBolt;
import eu.europeana.cloud.service.dps.storm.NotificationParameterKeys;
import eu.europeana.cloud.service.dps.storm.tuple.common.CommonTaskTuple;
import eu.europeana.cloud.service.dps.storm.tuple.common.ProcessingData;
import eu.europeana.cloud.service.dps.storm.tuple.common.RecordData;
import eu.europeana.cloud.service.dps.storm.tuple.common.TaskData;
import eu.europeana.cloud.service.mcs.exception.MCSException;
import eu.europeana.cloud.service.uis.exception.RecordDoesNotExistException;
import eu.europeana.enrichment.rest.client.report.Report;
import java.util.Map;
import java.util.Set;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.TupleImpl;
import org.apache.storm.tuple.Values;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Date;
import java.util.HashMap;
import java.util.Optional;
import java.util.UUID;

import static eu.europeana.cloud.service.dps.storm.AbstractDpsBolt.NOTIFICATION_STREAM_NAME;
import static eu.europeana.cloud.service.dps.test.TestConstants.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class HarvestingWriteRecordBoltTest {

    private final long TASK_ID = 1;
    private final String TASK_NAME = "TASK_NAME";
    private final byte[] FILE_DATA = "Data".getBytes();
    private static final String SENT_DATE = "2021-07-16T10:40:02.351Z";
    private OAIPMHHarvestingDetails oaipmhHarvestingDetails;
    private static final DataSet OUTPUT_DATASET =new DataSet();
    static {
        OUTPUT_DATASET.setProviderId(SOURCE+DATA_PROVIDER);
        OUTPUT_DATASET.setUri(URI.create("https://127.0.0.1:8080/mcs/data-providers/stormTestTopologyProvider/data-sets/sampleDataset"));
        OUTPUT_DATASET.setId("sampleDataset");
    }


    private final int retryAttemptsCount = Optional.ofNullable(RetryableMethodExecutor.OVERRIDE_ATTEMPT_COUNT).orElse(8);

    @Mock(name = "outputCollector")
    private OutputCollector outputCollector;

    @Mock(name = "recordServiceClient")
    private RecordServiceClient recordServiceClient;

    @Mock(name = "uisClient")
    private UISClient uisClient;

    @Captor
    ArgumentCaptor<Values> captor; /*= ArgumentCaptor.forClass(Values.class);*/

    @InjectMocks
    private HarvestingWriteRecordBolt oaiWriteRecordBoltT = new HarvestingWriteRecordBolt(
            new CassandraProperties(),
            "http://localhost:8080/mcs",
            "http://localhost:8080/uis",
            "user",
            "password",
            true);

    @BeforeEach
    void init() {
        when(outputCollector.emit(anyList())).thenReturn(null);
        oaipmhHarvestingDetails = new OAIPMHHarvestingDetails();
        oaipmhHarvestingDetails.setSchema(SOURCE + REPRESENTATION_NAME);
    }

    private CommonTaskTuple getStormTaskTuple() {
        CommonTaskTuple tuple = new CommonTaskTuple(
                new TaskData(TASK_ID, "sampleTaskName"),
                new RecordData(SOURCE_VERSION_URL, FILE_DATA),
                new ProcessingData());
        tuple.setParameters(prepareStormTaskTupleParameters());
        tuple.setOutputDatasetProvider(DATA_PROVIDER);
        tuple.setOutputDataset(OUTPUT_DATASET);
        tuple.setOutputRepresentationName(REPRESENTATION_NAME);
        tuple.setSentDate(SENT_DATE);
        return tuple;
    }

    private CommonTaskTuple getStormTaskTupleWithAdditionalLocalIdParam() {
        CommonTaskTuple tuple = new CommonTaskTuple(
                new TaskData(TASK_ID, "sampleTaskName"),
                new RecordData(SOURCE_VERSION_URL, FILE_DATA),
                new ProcessingData());
        tuple.setParameters(prepareStormTaskTupleParameters());
        tuple.setSentDate(SENT_DATE);
        tuple.setOutputDatasetProvider(DATA_PROVIDER);
        tuple.setOutputDataset(OUTPUT_DATASET);
        tuple.setOutputRepresentationName(REPRESENTATION_NAME);
        tuple.addParameter(PluginParameterKeys.ADDITIONAL_LOCAL_IDENTIFIER, "additionalLocalIdentifier");
        return tuple;
    }


    @Test
    void successfulExecuteStormTupleWithExistedCloudId() throws Exception {
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenReturn(cloudId);
        URI uri = new URI(SOURCE_VERSION_URL);
        when(recordServiceClient.createRepresentation(anyString(), anyString(), anyString(), any(), any(), any(InputStream.class),
                any(), anyString())).thenReturn(uri);

        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTuple());

        assertExecutionResults(false);

    }

    @Test
    void successfulExecuteStormTupleWithDeletedRecord() throws Exception {
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenReturn(cloudId);
        URI uri = new URI(SOURCE_VERSION_URL);
        when(recordServiceClient.createRepresentation(anyString(), anyString(), anyString(), any(UUID.class), anyString(), anyBoolean())).thenReturn(uri);

        CommonTaskTuple commonTaskTuple = getStormTaskTuple();
        commonTaskTuple.setMarkedAsDepublished(true);
        oaiWriteRecordBoltT.execute(anchorTuple, commonTaskTuple);

        assertExecutionResults(true);

    }

    @Test
    void shouldRetryBeforeFailingWhenThrowingMCSException() throws Exception {
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenReturn(cloudId);
        doThrow(MCSException.class).when(recordServiceClient)
                .createRepresentation(anyString(), anyString(), anyString(), any(), any(), any(InputStream.class),
                        any(), anyString());
        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTuple());
        assertFailingExpectationWhenCreatingRepresentation();
    }

    @Test
    void shouldRetryBeforeFailingWhenThrowingDriverException() throws Exception {
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER,SOURCE + LOCAL_ID)).thenReturn(cloudId);
        doThrow(DriverException.class).when(recordServiceClient)
                .createRepresentation(anyString(), anyString(), anyString(), any(), any(),
                        any(InputStream.class), anyString(), anyString());
        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTuple());
        assertFailingExpectationWhenCreatingRepresentation();
    }

    @Test
    void shouldRetryBeforeFailingWhenMappingAdditionalLocalId() throws Exception {
        //given
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenReturn(cloudId);

        when(uisClient.createMapping(cloudId.getId(), SOURCE + DATA_PROVIDER, "additionalLocalIdentifier")).thenThrow(
                CloudException.class);
        //when
        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTupleWithAdditionalLocalIdParam());

        //then
        verify(outputCollector, times(0)).emit(anyList());
//        verify(uisClient, times(retryAttemptsCount)).createMapping(anyString(), anyString(), anyString());
        verify(outputCollector, times(1)).emit(eq(AbstractDpsBolt.NOTIFICATION_STREAM_NAME), any(Tuple.class), anyList());

    }

    @Test
    void successfulExecuteStormTupleWithCreatingNewCloudId() throws Exception {
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudException exception = new CloudException("", new RecordDoesNotExistException(new ErrorInfo()));
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.getCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenThrow(exception);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenReturn(cloudId);
        URI uri = new URI(SOURCE_VERSION_URL);
        when(recordServiceClient.createRepresentation(anyString(), anyString(), anyString(), any(), any(), any(InputStream.class),
                any(), anyString())).thenReturn(uri);

        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTuple());

        assertExecutionResults(false);


    }

    @Test
    void shouldSuccessfullyExecuteStormTupleWithCreatingNewCloudIdAndAdditionalLocalIdMapping() throws Exception {
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudException exception = new CloudException("", new RecordDoesNotExistException(new ErrorInfo()));
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.getCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenThrow(exception);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenReturn(cloudId);
        when(uisClient.createMapping(cloudId.getId(), SOURCE + DATA_PROVIDER, "additionalLocalIdentifier")).thenReturn(true);
        URI uri = new URI(SOURCE_VERSION_URL);
        when(recordServiceClient.createRepresentation(anyString(), anyString(), anyString(), any(), any(), any(InputStream.class),
                any(), anyString())).thenReturn(uri);

        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTupleWithAdditionalLocalIdParam());

        assertExecutionResults(false);

    }

    @Test
    void shouldSuccessfullyExecuteStormTupleWhenAdditionalMappingAlreadyExist() throws Exception {
        //given
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudException exception = new CloudException("", new RecordDoesNotExistException(new ErrorInfo()));
        CloudId cloudId = mock(CloudId.class);
        when(cloudId.getId()).thenReturn(SOURCE + CLOUD_ID);
        when(uisClient.getCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenThrow(exception);
        when(uisClient.createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenReturn(cloudId);
        URI uri = new URI(SOURCE_VERSION_URL);
        when(recordServiceClient.createRepresentation(anyString(), anyString(), anyString(), any(), any(), any(InputStream.class),
                any(), anyString())).thenReturn(uri);

        //when
        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTupleWithAdditionalLocalIdParam());

        //then
        assertExecutionResults(false);
    }

    @Test
    void shouldRetryBeforeFailingWhenCreatingNewCloudId() throws Exception {
        Tuple anchorTuple = mock(TupleImpl.class);
        CloudException exception = new CloudException("", new RecordDoesNotExistException(new ErrorInfo()));
        when(uisClient.getCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID)).thenThrow(exception);
        doThrow(CloudException.class).when(uisClient).createCloudId(SOURCE + DATA_PROVIDER, SOURCE + LOCAL_ID);
        oaiWriteRecordBoltT.execute(anchorTuple, getStormTaskTuple());
        verify(outputCollector, times(0)).emit(anyList());
        verify(uisClient, times(retryAttemptsCount)).createCloudId(anyString(), anyString());
        verify(outputCollector, times(1)).emit(eq(AbstractDpsBolt.NOTIFICATION_STREAM_NAME), any(Tuple.class), anyList());

    }

    private void assertFailingExpectationWhenCreatingRepresentation() throws MCSException, IOException {
        verify(outputCollector, times(0)).emit(anyList());
        verify(recordServiceClient, times(retryAttemptsCount)).createRepresentation(anyString(), anyString(), anyString(), any(),
                any(),
                any(InputStream.class), any(), anyString());
        verify(outputCollector, times(1)).emit(eq(AbstractDpsBolt.NOTIFICATION_STREAM_NAME), any(Tuple.class), anyList());

    }

    private HashMap<String, String> prepareStormTaskTupleParameters() {
        HashMap<String, String> parameters = new HashMap<>();
        parameters.put(PluginParameterKeys.EUROPEANA_ID, SOURCE + LOCAL_ID);
        parameters.put(PluginParameterKeys.MESSAGE_PROCESSING_START_TIME_IN_MS, new Date().getTime() + "");
        return parameters;
    }

    private void assertExecutionResults(boolean markedDepublished) {
        verify(outputCollector, times(1)).emit(eq(NOTIFICATION_STREAM_NAME), any(Tuple.class), captor.capture());
        assertThat(captor.getAllValues().size(), is(1));
        Values value = captor.getAllValues().get(0);
        assertEquals(3, value.size());
        assertEquals(TASK_ID, value.get(0));
        Map<String, String> parameters = (Map<String, String>) value.get(1);
        assertEquals(SOURCE_VERSION_URL, parameters.get(NotificationParameterKeys.RESOURCE));
        assertNull(parameters.get(PluginParameterKeys.RESOURCE_URL));
        assertNull(parameters.get(PluginParameterKeys.OUTPUT_URL));
        if(markedDepublished)   {
            assertEquals("true",parameters.get(PluginParameterKeys.MARKED_AS_DEPUBLISHED));
        }else{
            assertNull(parameters.get(PluginParameterKeys.MARKED_AS_DEPUBLISHED));
        }
        Set<Report> reportSet= (Set<Report>) value.get(2);
        assertTrue(reportSet.isEmpty());
    }
}


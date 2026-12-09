package eu.europeana.cloud.service.dps.storm.io;


import eu.europeana.cloud.client.uis.rest.CloudException;
import eu.europeana.cloud.client.uis.rest.UISClient;
import eu.europeana.cloud.common.properties.CassandraProperties;
import eu.europeana.cloud.service.commons.utils.RetryableMethodExecutor;
import eu.europeana.cloud.service.dps.PluginParameterKeys;
import eu.europeana.cloud.service.dps.storm.tuple.common.CommonTaskTuple;

import java.net.MalformedURLException;

/**
 * Stores a Record on the cloud for the harvesting topology.
 * <p/>
 * Receives a byte array representing a Record from a tuple, creates and stores a new Record on the cloud, and emits the URL of
 * the newly created record.
 */
public class HarvestingWriteRecordBolt extends WriteRecordBolt {

  public static final String ERROR_MSG_WHILE_CREATING_CLOUD_ID = "Error while creating CloudId";
  public static final String ERROR_MSG_WHILE_MAPPING_LOCAL_CLOUD_ID = "Error while mapping localId to cloudId";
  private static final long serialVersionUID = 1L;
  private final String ecloudUisAddress;
  private final String topologyUserName;
  private final String topologyUserPassword;
  private transient UISClient uisClient;

  public HarvestingWriteRecordBolt(CassandraProperties cassandraProperties,
                                   String ecloudMcsAddress,
                                   String ecloudUisAddress,
                                   String topologyUserName,
                                   String topologyUserPassword,
                                   boolean topologyCreatingNewData) {
    super(cassandraProperties, ecloudMcsAddress, topologyUserName, topologyUserPassword, topologyCreatingNewData);
    this.topologyUserName = topologyUserName;
    this.topologyUserPassword = topologyUserPassword;
    this.ecloudUisAddress = ecloudUisAddress;
  }


  @Override
  public void prepare() {
    uisClient = new UISClient(ecloudUisAddress, topologyUserName, topologyUserPassword);
    super.prepare();
  }

  @Override
  protected RecordWriteParams prepareWriteParameters(CommonTaskTuple commonTaskTuple) throws CloudException, MalformedURLException {
    String providerId = commonTaskTuple.getOutputDatasetProvider();
    String cloudId;
    if (commonTaskTuple.containsEdm()) {
      String europeanaId = commonTaskTuple.getParameter(PluginParameterKeys.EUROPEANA_ID);
      String additionalLocalIdentifier = commonTaskTuple.getParameter(PluginParameterKeys.ADDITIONAL_LOCAL_IDENTIFIER);
      cloudId = getCloudId(providerId, europeanaId, additionalLocalIdentifier);
    } else {
      cloudId = getCloudId(providerId);
    }

    String representationName = commonTaskTuple.getOutputRepresentationName();
    if ((representationName == null || representationName.isEmpty())) {
      representationName = commonTaskTuple.getParameter(PluginParameterKeys.SCHEMA_NAME);
    }

      var writeParams = new RecordWriteParams();
      writeParams.setCloudId(cloudId);
      writeParams.setRepresentationName(representationName);
      writeParams.setProviderId(providerId);
      writeParams.setNewVersion(generateNewVersionId(commonTaskTuple));
      writeParams.setNewFileName(generateNewFileName(commonTaskTuple));
      writeParams.setDataSetId(commonTaskTuple.getOutputDatasetId());
      return writeParams;
  }

    protected String getCloudId(String providerId) throws CloudException {
        return createCloudId(providerId);
    }

    private String createCloudId(String providerId) throws CloudException {
        return RetryableMethodExecutor.executeOnRest(ERROR_MSG_WHILE_CREATING_CLOUD_ID, () ->
                uisClient.createCloudId(providerId).getId());
    }

  protected String getCloudId(String providerId, String europeanaId, String additionalLocalIdentifier) throws CloudException {
    String result = createCloudId(providerId, europeanaId);

    if (additionalLocalIdentifier != null) {
      attachAdditionalLocalIdentifier(additionalLocalIdentifier, result, providerId);
    }
    return result;
  }

  private void attachAdditionalLocalIdentifier(String additionalLocalIdentifier, String cloudId, String providerId)
          throws CloudException {
    RetryableMethodExecutor.executeOnRest(ERROR_MSG_WHILE_MAPPING_LOCAL_CLOUD_ID, () ->
            uisClient.createMapping(cloudId, providerId, additionalLocalIdentifier)
    );
  }

  private String createCloudId(String providerId, String europeanaId) throws CloudException {
    return RetryableMethodExecutor.executeOnRest(ERROR_MSG_WHILE_CREATING_CLOUD_ID, () ->
            uisClient.createCloudId(providerId, europeanaId).getId());
  }
}




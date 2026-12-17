package org.youdatax.datap.service;

import org.eclipse.edc.connector.dataplane.spi.DataFlow;
import org.eclipse.edc.connector.dataplane.spi.provision.ResourceDefinitionGeneratorManager;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.types.domain.transfer.DataFlowProvisionMessage;
import org.eclipse.edc.spi.types.domain.transfer.DataFlowResponseMessage;

public class ConsumerDataPlaneManager extends AbstractDataPlaneManager {
	
    private String runtimeId;	
    private ResourceDefinitionGeneratorManager resourceDefinitionGeneratorManager;	

    public StatusResult<DataFlowResponseMessage> provision(DataFlowProvisionMessage message) {
        var dataFlow = DataFlow.Builder.newInstance()
                .id(message.getProcessId())
                .destination(message.getDestination())
                .callbackAddress(message.getCallbackAddress())
                .traceContext(telemetry.getCurrentTraceContext())
                .properties(message.getProperties())
                .transferType(message.getTransferType())
                .runtimeId(runtimeId)
                .build();

        var resources = resourceDefinitionGeneratorManager.generateConsumerResourceDefinition(dataFlow);
        if (resources.isEmpty()) {
            dataFlow.transitionToNotified();
        } else {
            dataFlow.addResourceDefinitions(resources);
            dataFlow.transitionToProvisioning();
        }

        update(dataFlow);

        return StatusResult.success(DataFlowResponseMessage.Builder.newInstance()
                .provisioning(!resources.isEmpty())
                .build());
    }
}

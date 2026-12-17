package org.youdatax.datap.service;

import static java.lang.String.format;
import static org.eclipse.edc.spi.response.ResponseStatus.ERROR_RETRY;
import static org.eclipse.edc.spi.result.Result.success;
import static org.eclipse.edc.spi.types.domain.transfer.FlowType.PULL;
import static org.eclipse.edc.spi.types.domain.transfer.FlowType.PUSH;

import org.eclipse.edc.connector.dataplane.spi.DataFlow;
import org.eclipse.edc.connector.dataplane.spi.edr.EndpointDataReferenceServiceRegistry;
import org.eclipse.edc.connector.dataplane.spi.provision.ResourceDefinitionGeneratorManager;
import org.eclipse.edc.connector.dataplane.spi.registry.TransferServiceRegistry;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.result.Result;
import org.eclipse.edc.spi.result.ServiceResult;
import org.eclipse.edc.spi.result.StoreFailure;
import org.eclipse.edc.spi.types.domain.DataAddress;
import org.eclipse.edc.spi.types.domain.transfer.DataFlowResponseMessage;
import org.eclipse.edc.spi.types.domain.transfer.DataFlowStartMessage;

public class ProviderDataPlaneManager extends AbstractDataPlaneManager {

    private String runtimeId;	
    private TransferServiceRegistry transferServiceRegistry;    
    private EndpointDataReferenceServiceRegistry endpointDataReferenceServiceRegistry;    
    private ResourceDefinitionGeneratorManager resourceDefinitionGeneratorManager;		

    public Result<Void> validate(DataFlowStartMessage dataRequest) {
        if (PULL.equals(dataRequest.getFlowType())) {
            return success();
        } else {
            var transferService = transferServiceRegistry.resolveTransferService(dataRequest);
            if (transferService != null) {
                return transferService.validate(dataRequest);
            }

            if (resourceDefinitionGeneratorManager.sourceTypes().contains(dataRequest.getSourceDataAddress().getType())) {
                return Result.success();
            }

            return Result.failure(format("Cannot find a transfer Service that can handle %s source and %s destination",
                    dataRequest.getSourceType(), dataRequest.getDestinationType()));
        }
    }    
    
    public StatusResult<DataFlowResponseMessage> start(DataFlowStartMessage startMessage) {
        var existingDataFlow = store.findByIdAndLease(startMessage.getProcessId());

        if (existingDataFlow.failed()) {
            if (existingDataFlow.reason() == StoreFailure.Reason.NOT_FOUND) {
                var dataFlow = createNewDataFlow(startMessage);

                var resources = resourceDefinitionGeneratorManager.generateProviderResourceDefinition(dataFlow);
                if (!resources.isEmpty()) {
                    dataFlow.addResourceDefinitions(resources);
                    dataFlow.transitionToProvisioning();
                    update(dataFlow);
                    return StatusResult.success(DataFlowResponseMessage.Builder.newInstance()
                            .provisioning(true)
                            .build());
                } else {
                    return triggerDataFlow(dataFlow)
                            .map(edr -> DataFlowResponseMessage.Builder.newInstance().dataAddress(edr).build());
                }
            }

            return StatusResult.from(existingDataFlow).mapFailure();
        }

        var dataFlow = existingDataFlow.getContent();
        if (!dataFlow.isProvisionCompleted()) {
            return StatusResult.failure(ERROR_RETRY, "Provisioning has not completed");
        }

        return triggerDataFlow(dataFlow)
                .map(edr -> DataFlowResponseMessage.Builder.newInstance().dataAddress(edr).build());
    }	
    
    private DataFlow createNewDataFlow(DataFlowStartMessage startMessage) {
        return DataFlow.Builder.newInstance()
                .id(startMessage.getProcessId())
                .source(startMessage.getSourceDataAddress())
                .destination(startMessage.getDestinationDataAddress())
                .callbackAddress(startMessage.getCallbackAddress())
                .traceContext(telemetry.getCurrentTraceContext())
                .properties(startMessage.getProperties())
                .transferType(startMessage.getTransferType())
                .runtimeId(runtimeId)
                .participantId(startMessage.getParticipantId())
                .assetId(startMessage.getAssetId())
                .agreementId(startMessage.getAgreementId())
                .build();
    }   
    
    private StatusResult<DataAddress> triggerDataFlow(DataFlow dataFlow) {
        var edr = switch (dataFlow.getTransferType().flowType()) {
            case PULL -> handlePull(dataFlow);
            case PUSH -> handlePush(dataFlow);
        };

        return edr
                .flatMap(result -> {
                    if (result.succeeded()) {
                        return StatusResult.success(result.getContent());
                    } else {
                        return StatusResult.failure(ERROR_RETRY, result.getFailureDetail());
                    }
                })
                .onSuccess(m -> start(dataFlow));
    }
    
    private void start(DataFlow dataFlow) {
        if (dataFlow.getTransferType().flowType() == PULL) {
            dataFlow.transitionToStarted(runtimeId);
        } else if (dataFlow.getTransferType().flowType() == PUSH) {
            dataFlow.transitToReceived(runtimeId);
        }

        update(dataFlow);
    }    
    
    private ServiceResult<DataAddress> handlePull(DataFlow dataFlow) {
        return endpointDataReferenceServiceRegistry.create(dataFlow, dataFlow.getSource())
                .onFailure(f -> monitor.warning("Error obtaining EDR DataAddress: %s".formatted(f.getFailureDetail())));
    }

    private ServiceResult<DataAddress> handlePush(DataFlow dataFlow) {
        var responseChannelType = dataFlow.getTransferType().responseChannelType();
        if (responseChannelType != null) {
            monitor.debug("PUSH dataflow with responseChannel '%s' received. Will generate data address".formatted(responseChannelType));
            return endpointDataReferenceServiceRegistry.createResponseChannel(dataFlow, dataFlow.getSource().getResponseChannel());
        }
        return ServiceResult.success();
    }    
}

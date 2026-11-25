package com.deployagram.demo.bookoverflow;

import com.deployagram.callrecorder.CallRecorder;
import com.deployagram.docs.living.logger.jdk.rest.client.DiagramLoggerClient;
import com.deployagram.living.environment.DeployagramEnvironment;

/**
 * Records the test's own calls to BookOverflow, as the Proxy would. Without a Proxy, nothing else records these calls, so
 * the test records them. The caller is AppA, as the Java demos name it.
 */
final class InboundCalls {

    static final String CALLER = "AppA";
    static final String CALLEE = "BookOverflow";

    private InboundCalls() {
    }

    /** A recorder for AppA's calls to BookOverflow, writing to the Collector this environment is using. */
    static CallRecorder recorder() {
        int collectorPort = DeployagramEnvironment.getMappedPortForLoggerIfRunning()
                .orElseThrow(() -> new IllegalStateException("The Deployagram Collector is not running"));
        return new CallRecorder(new DiagramLoggerClient("localhost", collectorPort), CALLER, CALLEE);
    }
}

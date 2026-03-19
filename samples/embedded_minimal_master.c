/**
 * Minimal embedded WebRTC master example - NO signaling dependency.
 *
 * This example demonstrates how to use the core WebRTC PeerConnection API
 * without any AWS KVS signaling. It only depends on:
 *   - libkvsWebrtcClient (core WebRTC stack: ICE/DTLS/SRTP/RTP/SDP)
 *   - kvspicUtils + kvspicState (basic utilities)
 *   - OpenSSL or MbedTLS (crypto backend)
 *   - libsrtp2 (SRTP)
 *   - usrsctp (data channel, optional with -DENABLE_DATA_CHANNEL=OFF)
 *
 * NOT required: libwebsockets, kvsCommonLws, kvsWebrtcSignalingClient
 *
 * On an embedded platform, you would exchange the SDP offer/answer and ICE
 * candidates via your own transport: MQTT, CoAP, serial port, HTTP, etc.
 *
 * Build:
 *   mkdir build && cd build
 *   cmake .. -DBUILD_SAMPLE=ON -DUSE_MBEDTLS=ON -DUSE_OPENSSL=OFF \
 *            -DENABLE_DATA_CHANNEL=OFF -DBUILD_STATIC_LIBS=ON -DBUILD_TEST=OFF
 *   make embedded_minimal_master
 */

#include <com/amazonaws/kinesis/video/webrtcclient/Include.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>

#define EMBEDDED_MASTER_LOG_TAG "[EmbeddedMaster]"

/* ===================================================================
 * USER-PROVIDED SIGNALING HOOKS
 * Replace these stubs with your actual transport (MQTT, serial, etc.)
 * =================================================================== */

/**
 * Send local SDP or ICE candidate string to the remote peer.
 * On embedded, this could be: MQTT publish, UART write, HTTP POST, etc.
 */
static STATUS sendMessageToPeer(const CHAR* pMessage, UINT32 messageLen)
{
    /* TODO: Replace with your actual transport implementation */
    printf("%s [Signaling-TX] Sending %u bytes to peer:\n%.256s%s\n", EMBEDDED_MASTER_LOG_TAG, messageLen, pMessage,
           messageLen > 256 ? "\n... (truncated)" : "");
    return STATUS_SUCCESS;
}

/**
 * Receive SDP or ICE candidate string from the remote peer.
 * This is a blocking call that waits for the next message.
 * On embedded, this could be: MQTT subscribe callback, UART read, etc.
 *
 * Returns STATUS_SUCCESS and fills pBuffer, or error if timeout/failure.
 */
static STATUS receiveMessageFromPeer(CHAR* pBuffer, UINT32 bufferLen, PUINT32 pActualLen)
{
    /* TODO: Replace with your actual transport implementation */
    printf("%s [Signaling-RX] Waiting for message from peer (paste SDP/candidate, end with empty line):\n", EMBEDDED_MASTER_LOG_TAG);

    UINT32 offset = 0;
    CHAR line[4096];

    while (fgets(line, sizeof(line), stdin) != NULL) {
        UINT32 lineLen = (UINT32) strlen(line);
        /* Empty line (just newline) signals end of input */
        if (lineLen <= 1) {
            break;
        }
        if (offset + lineLen < bufferLen) {
            memcpy(pBuffer + offset, line, lineLen);
            offset += lineLen;
        }
    }

    pBuffer[offset] = '\0';
    *pActualLen = offset;
    return (offset > 0) ? STATUS_SUCCESS : STATUS_NULL_ARG;
}

/* ===================================================================
 * WebRTC Callbacks
 * =================================================================== */

static volatile ATOMIC_BOOL gConnected = FALSE;
static volatile ATOMIC_BOOL gCandidateGatheringDone = FALSE;

static VOID onIceCandidateHandler(UINT64 customData, PCHAR candidateStr)
{
    UNUSED_PARAM(customData);

    if (candidateStr == NULL) {
        printf("%s ICE candidate gathering done\n", EMBEDDED_MASTER_LOG_TAG);
        ATOMIC_STORE_BOOL(&gCandidateGatheringDone, TRUE);
        return;
    }

    printf("%s New local ICE candidate: %.128s...\n", EMBEDDED_MASTER_LOG_TAG, candidateStr);

    /* Send candidate to remote peer via your signaling transport */
    sendMessageToPeer(candidateStr, (UINT32) strlen(candidateStr));
}

static VOID onConnectionStateChangeHandler(UINT64 customData, RTC_PEER_CONNECTION_STATE newState)
{
    UNUSED_PARAM(customData);

    printf("%s Connection state changed to: %d\n", EMBEDDED_MASTER_LOG_TAG, newState);

    switch (newState) {
        case RTC_PEER_CONNECTION_STATE_CONNECTED:
            printf("%s Peer connected!\n", EMBEDDED_MASTER_LOG_TAG);
            ATOMIC_STORE_BOOL(&gConnected, TRUE);
            break;
        case RTC_PEER_CONNECTION_STATE_FAILED:
        case RTC_PEER_CONNECTION_STATE_CLOSED:
        case RTC_PEER_CONNECTION_STATE_DISCONNECTED:
            printf("%s Peer disconnected/failed\n", EMBEDDED_MASTER_LOG_TAG);
            ATOMIC_STORE_BOOL(&gConnected, FALSE);
            break;
        default:
            break;
    }
}

static VOID onFrameHandler(UINT64 customData, PFrame pFrame)
{
    UNUSED_PARAM(customData);
    printf("%s Received frame: size=%u, ts=%" PRIu64 "\n", EMBEDDED_MASTER_LOG_TAG, pFrame->size, pFrame->presentationTs);
}

/* ===================================================================
 * Main
 * =================================================================== */

INT32 main(INT32 argc, CHAR* argv[])
{
    UNUSED_PARAM(argc);
    UNUSED_PARAM(argv);

    STATUS retStatus = STATUS_SUCCESS;
    RtcConfiguration rtcConfig;
    PRtcPeerConnection pPeerConnection = NULL;
    PRtcRtpTransceiver pVideoTransceiver = NULL;
    PRtcRtpTransceiver pAudioTransceiver = NULL;
    RtcMediaStreamTrack videoTrack;
    RtcMediaStreamTrack audioTrack;
    RtcSessionDescriptionInit offerSdp, answerSdp;
    RtcRtpTransceiverInit transceiverInit;
    CHAR messageBuffer[MAX_SESSION_DESCRIPTION_INIT_SDP_LEN + 1];
    UINT32 messageLen = 0;

    SET_INSTRUMENTED_ALLOCATORS();

    /* Step 1: Initialize the WebRTC library (must be called once) */
    CHK_STATUS(initKvsWebRtc());
    printf("%s WebRTC initialized\n", EMBEDDED_MASTER_LOG_TAG);

    /* Step 2: Configure PeerConnection
     * For embedded/LAN scenarios, you may only need STUN (or no servers at all).
     * For NAT traversal, add a STUN/TURN server. */
    MEMSET(&rtcConfig, 0, SIZEOF(RtcConfiguration));

    /* Optional: Add a public STUN server for NAT traversal */
    STRNCPY(rtcConfig.iceServers[0].urls, "stun:stun.l.google.com:19302", MAX_ICE_CONFIG_URI_LEN);

    /* For embedded, use smaller certificates to reduce CPU overhead */
    rtcConfig.kvsRtcConfiguration.generatedCertificateBits = 1024;
    rtcConfig.kvsRtcConfiguration.generateRSACertificate = FALSE; /* ECDSA is faster */

    /* Step 3: Create PeerConnection */
    CHK_STATUS(createPeerConnection(&rtcConfig, &pPeerConnection));
    printf("%s PeerConnection created\n", EMBEDDED_MASTER_LOG_TAG);

    /* Step 4: Register callbacks */
    CHK_STATUS(peerConnectionOnIceCandidate(pPeerConnection, (UINT64) NULL, onIceCandidateHandler));
    CHK_STATUS(peerConnectionOnConnectionStateChange(pPeerConnection, (UINT64) NULL, onConnectionStateChangeHandler));

    /* Step 5: Add media transceivers
     * As a master/sender, we add video and audio tracks */
    MEMSET(&videoTrack, 0, SIZEOF(RtcMediaStreamTrack));
    videoTrack.kind = MEDIA_STREAM_TRACK_KIND_VIDEO;
    videoTrack.codec = RTC_CODEC_H264_PROFILE_42E01F_LEVEL_ASYMMETRY_ALLOWED_PACKETIZATION_MODE;
    STRNCPY(videoTrack.streamId, "embedded-stream", MAX_MEDIA_STREAM_ID_LEN);
    STRNCPY(videoTrack.trackId, "embedded-video", MAX_MEDIA_STREAM_ID_LEN);

    MEMSET(&transceiverInit, 0, SIZEOF(RtcRtpTransceiverInit));
    transceiverInit.direction = RTC_RTP_TRANSCEIVER_DIRECTION_SENDRECV;

    CHK_STATUS(addTransceiver(pPeerConnection, &videoTrack, &transceiverInit, &pVideoTransceiver));
    CHK_STATUS(transceiverOnFrame(pVideoTransceiver, (UINT64) NULL, onFrameHandler));

    MEMSET(&audioTrack, 0, SIZEOF(RtcMediaStreamTrack));
    audioTrack.kind = MEDIA_STREAM_TRACK_KIND_AUDIO;
    audioTrack.codec = RTC_CODEC_OPUS;
    STRNCPY(audioTrack.streamId, "embedded-stream", MAX_MEDIA_STREAM_ID_LEN);
    STRNCPY(audioTrack.trackId, "embedded-audio", MAX_MEDIA_STREAM_ID_LEN);

    CHK_STATUS(addTransceiver(pPeerConnection, &audioTrack, &transceiverInit, &pAudioTransceiver));

    printf("%s Transceivers added (H264 video + Opus audio)\n", EMBEDDED_MASTER_LOG_TAG);

    /* ===================================================================
     * SDP Offer/Answer Exchange - Via YOUR signaling transport
     *
     * MASTER role: Wait for an offer from the viewer, then reply with answer.
     * If you want to be the offerer, swap the createOffer/createAnswer logic.
     * =================================================================== */

    printf("%s Waiting for SDP offer from remote peer...\n", EMBEDDED_MASTER_LOG_TAG);

    /* Receive the remote SDP offer */
    CHK_STATUS(receiveMessageFromPeer(messageBuffer, SIZEOF(messageBuffer), &messageLen));

    MEMSET(&offerSdp, 0, SIZEOF(RtcSessionDescriptionInit));
    offerSdp.type = SDP_TYPE_OFFER;
    STRNCPY(offerSdp.sdp, messageBuffer, MAX_SESSION_DESCRIPTION_INIT_SDP_LEN);

    CHK_STATUS(setRemoteDescription(pPeerConnection, &offerSdp));
    printf("%s Remote SDP offer set\n", EMBEDDED_MASTER_LOG_TAG);

    /* Create and send answer */
    MEMSET(&answerSdp, 0, SIZEOF(RtcSessionDescriptionInit));
    CHK_STATUS(createAnswer(pPeerConnection, &answerSdp));
    CHK_STATUS(setLocalDescription(pPeerConnection, &answerSdp));
    printf("%s Local SDP answer created\n", EMBEDDED_MASTER_LOG_TAG);

    /* Send the SDP answer to remote peer */
    sendMessageToPeer(answerSdp.sdp, (UINT32) strlen(answerSdp.sdp));

    /* ===================================================================
     * ICE Candidate Exchange
     *
     * Local candidates are sent in onIceCandidateHandler callback above.
     * Remote candidates need to be received and added here.
     * =================================================================== */

    printf("%s Receiving remote ICE candidates (send empty line when done)...\n", EMBEDDED_MASTER_LOG_TAG);

    while (TRUE) {
        messageLen = 0;
        retStatus = receiveMessageFromPeer(messageBuffer, SIZEOF(messageBuffer), &messageLen);
        if (retStatus != STATUS_SUCCESS || messageLen == 0) {
            printf("%s Done receiving ICE candidates\n", EMBEDDED_MASTER_LOG_TAG);
            break;
        }
        CHK_STATUS(addIceCandidate(pPeerConnection, messageBuffer));
        printf("%s Added remote ICE candidate\n", EMBEDDED_MASTER_LOG_TAG);
    }
    retStatus = STATUS_SUCCESS;

    /* ===================================================================
     * Wait for connection and send media
     * =================================================================== */

    printf("%s Waiting for peer connection...\n", EMBEDDED_MASTER_LOG_TAG);

    /* Simple polling - on embedded you'd use your RTOS event/semaphore */
    UINT32 waitCount = 0;
    while (!ATOMIC_LOAD_BOOL(&gConnected) && waitCount < 30) {
        THREAD_SLEEP(1 * HUNDREDS_OF_NANOS_IN_A_SECOND);
        waitCount++;
        printf("%s Waiting... (%u/30s)\n", EMBEDDED_MASTER_LOG_TAG, waitCount);
    }

    if (!ATOMIC_LOAD_BOOL(&gConnected)) {
        printf("%s Connection timed out\n", EMBEDDED_MASTER_LOG_TAG);
        retStatus = STATUS_OPERATION_TIMED_OUT;
        goto CleanUp;
    }

    printf("%s Connected! Sending dummy video frames...\n", EMBEDDED_MASTER_LOG_TAG);

    /* Send some dummy frames as a demonstration.
     * On a real embedded device, replace this with your camera/encoder output. */
    {
        Frame frame;
        BYTE dummyData[128];
        MEMSET(dummyData, 0xAB, SIZEOF(dummyData));

        frame.frameData = dummyData;
        frame.size = SIZEOF(dummyData);
        frame.presentationTs = 0;
        frame.flags = FRAME_FLAG_KEY_FRAME;

        UINT32 i;
        for (i = 0; i < 150 && ATOMIC_LOAD_BOOL(&gConnected); i++) {
            frame.presentationTs = i * (HUNDREDS_OF_NANOS_IN_A_SECOND / 25); /* 25 FPS */
            retStatus = writeFrame(pVideoTransceiver, &frame);
            if (retStatus != STATUS_SUCCESS && retStatus != STATUS_SRTP_NOT_READY_YET) {
                printf("%s writeFrame failed: 0x%08x\n", EMBEDDED_MASTER_LOG_TAG, retStatus);
            }
            THREAD_SLEEP(HUNDREDS_OF_NANOS_IN_A_SECOND / 25);
        }
    }

    printf("%s Done sending frames\n", EMBEDDED_MASTER_LOG_TAG);

CleanUp:
    if (retStatus != STATUS_SUCCESS) {
        printf("%s Failed with status 0x%08x\n", EMBEDDED_MASTER_LOG_TAG, retStatus);
    }

    if (pPeerConnection != NULL) {
        freePeerConnection(&pPeerConnection);
    }

    deinitKvsWebRtc();
    printf("%s Cleanup complete\n", EMBEDDED_MASTER_LOG_TAG);

    RESET_INSTRUMENTED_ALLOCATORS();

    return STATUS_FAILED(retStatus) ? EXIT_FAILURE : EXIT_SUCCESS;
}

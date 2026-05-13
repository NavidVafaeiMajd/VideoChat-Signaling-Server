import express from "express";
import { Server } from "socket.io";
import * as httpolyglot from "@httptoolkit/httpolyglot";
import path from "path";
import * as mediasoup from "mediasoup";

const app = express();

const __dirname = path.resolve();

app.get("/", (req, res) => {
  res.send("hello");
});

const httpsServer = httpolyglot.createServer({}, app);

httpsServer.listen(9000, "localhost", () => {
  console.log("server listening on port 9000");
});

const io = new Server(httpsServer);

let worker;
let router;
let producerTransport;
let consumerTransport;
let producer;
let consumer;

const createWorker = async () => {
  const worker = await mediasoup.createWorker({
    rtcMinPort: 2000,
    rtcMaxPort: 2020,
  });

  console.log(`worker pid ${worker.pid}`);

  worker.on("died", () => {
    console.log("mediasoup worker died");

    setTimeout(() => {
      process.exit(1);
    }, 2000);
  });

  return worker;
};

(async () => {
  worker = await createWorker();
})();

const mediaCodecs = [
  {
    kind: "audio",
    mimeType: "audio/opus",
    clockRate: 48000,
    channels: 2,
  },
  {
    kind: "video",
    mimeType: "video/VP8",
    clockRate: 90000,
    parameters: {
      "x-google-start-bitrate": 1000,
    },
  },
];


io.on("connection", async (socket) => {
  console.log("connected:", socket.id);

    router = await worker.createRouter({ mediaCodecs });


  socket.on("getRouterRtpCapabilities", (callback) => {
    console.log(callback);
    callback(router.rtpCapabilities);
  });

  socket.on("createWebRtcTransport", async ({ sender }, callback) => {
    console.log(`is this a sender req?${sender}`);
    if (sender) producerTransport = await createWebRtcTransport(callback);
    else consumerTransport = await createWebRtcTransport(callback);
  });
  console.log(
    "producerTransport... ",
    producerTransport,
    "consumerTransport... ",
    consumerTransport,
  );

  socket.on("transport-connect", async ({ dtlsParameters }) => {
    console.log("DTLS PARAMS... ", { dtlsParameters });
    await producerTransport.connect({ dtlsParameters });
  });

  socket.on(
    "transport-produce",
    async ({ kind, rtpParameters, appData }, callback) => {
      try {
        producer = await producerTransport.produce({
          kind,
          rtpParameters,
          appData,
        });

        console.log("Producer ID:", producer.id);

        producer.on("transportclose", () => {
          console.log("transport for this producer closed");
          producer.close();
        });

        callback({
          id: producer.id,
        });
      } catch (err) {
        console.log(err);
      }
    },
  );

socket.on("transport-recv-connect", async ({ dtlsParameters }) => {
  await consumerTransport.connect({ dtlsParameters });
});


  socket.on("consume", async ({ rtpCapabilities }, callback) => {
    try {
      // check if the router can consume the specified producer
      if (
        router.canConsume({
          producerId: producer.id,
          rtpCapabilities,
        })
      ) {
        // transport can now consume and return a consumer
        consumer = await consumerTransport.consume({
          producerId: producer.id,
          rtpCapabilities,
          paused: true,
        });

        consumer.on("transportclose", () => {
          console.log("transport close from consumer");
        });

        consumer.on("producerclose", () => {
          console.log("producer of consumer closed");
        });

        // from the consumer extract the following params
        // to send back to the Client
        const params = {
          id: consumer.id,
          producerId: producer.id,
          kind: consumer.kind,
          rtpParameters: consumer.rtpParameters,
        };

        // send the parameters to the client
        callback({ params });
      }
    } catch (error) {
      console.log(error.message);
      callback({
        params: {
          error: error,
        },
      });
    }
  });

    socket.on("consumer-resume", async () => {
      console.log("consumer resume");
      await consumer.resume();
    });

  
  socket.on("disconnect", () => {
    console.log("disconnected:", socket.id);
  });
});

const createWebRtcTransport = async (callback) => {
  try {
    const webRtcTransport_option = {
      listenIps: [
        {
          ip: "0.0.0.0",
          announcedIp: "127.0.0.1"
        },
      ],
      enableUdp: true,
      enableTcp: true,
      preferUdp: true,
    };

    let transport = await router.createWebRtcTransport(webRtcTransport_option);

    transport.on("dtlsstatechange", (dataState) => {
      if (dataState === "closed") {
        transport.close();
      }
    });
    transport.on("close", () => {
      console.log("transport closed");
    });

    callback({
      params: {
        id: transport.id,
        iceParameters: transport.iceParameters,
        iceCandidates: transport.iceCandidates,
        dtlsParameters: transport.dtlsParameters,
      },
    });

    return transport;
  } catch (err) {
    console.log(err);
    callback({
      params: {
        error: err,
      },
    });
  }
};

import React from "react";
import { Composition } from "remotion";
import { OxmqArchitecture } from "./OxmqArchitecture";
import { JobLifecycleMotion } from "./compositions/JobLifecycleMotion";
import { DagWorkflowMotion } from "./compositions/DagWorkflowMotion";
import { BatchDequeueMotion } from "./compositions/BatchDequeueMotion";
import { BackpressureMotion } from "./compositions/BackpressureMotion";

export const Root: React.FC = () => {
  return (
    <>
      {/* Motion Compositions (Videos & Animated GIFs) */}
      <Composition
        id="OxmqArchitecture"
        component={OxmqArchitecture}
        durationInFrames={960}
        fps={30}
        width={1920}
        height={1080}
      />
      <Composition
        id="JobLifecycleMotion"
        component={JobLifecycleMotion}
        durationInFrames={360}
        fps={30}
        width={1920}
        height={1080}
      />
      <Composition
        id="DagWorkflowMotion"
        component={DagWorkflowMotion}
        durationInFrames={360}
        fps={30}
        width={1920}
        height={1080}
      />
      <Composition
        id="BatchDequeueMotion"
        component={BatchDequeueMotion}
        durationInFrames={300}
        fps={30}
        width={1920}
        height={1080}
      />
      <Composition
        id="BackpressureMotion"
        component={BackpressureMotion}
        durationInFrames={300}
        fps={30}
        width={1920}
        height={1080}
      />
    </>
  );
};

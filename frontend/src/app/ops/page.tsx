import type { Metadata } from "next";
import OpsConsole from "@/components/OpsConsole";

export const metadata: Metadata = {
  title: "Blinkut | Operations Desk",
  description:
    "Live inventory invariant monitoring, outbox backlog inspection, DLQ replay, and atomic hub restocking.",
};

export default function OpsPage() {
  return <OpsConsole />;
}

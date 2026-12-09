import type { Metadata } from "next";
import OpsView from "./OpsView";

export const metadata: Metadata = { title: "Ops map · DeliverIt" };

export default function OpsPage() {
  return <OpsView />;
}

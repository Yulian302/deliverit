import { redirect } from "next/navigation";

// The customer view (`/`) arrives with the customer slice; until then the
// app starts at the login page.
export default function Home() {
  redirect("/login");
}

import "reactflow/dist/style.css";
import "./globals.css";

export const metadata = {
  title: "IceStream",
  description: "Real-time lakehouse observability — a self-healing data pipeline",
};

export default function RootLayout({ children }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}

import { MobileSidebar, Sidebar } from "@/components/docs/sidebar";
import { loadSidebar } from "@/lib/docs";

export default async function DocsLayout({ children }: { children: React.ReactNode }) {
  const sections = await loadSidebar();
  return (
    <div className="container w-full flex-1 lg:grid lg:grid-cols-[13rem_minmax(0,1fr)] lg:gap-12">
      <aside className="hidden lg:block">
        <div className="sticky top-16 max-h-[calc(100vh-4rem)] overflow-y-auto py-10">
          <Sidebar sections={sections} />
        </div>
      </aside>
      <MobileSidebar sections={sections} />
      {children}
    </div>
  );
}

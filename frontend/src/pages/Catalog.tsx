import { useState } from "react";
import {
  ArrowDown,
  ArrowUpRight,
  BookOpen,
  Database,
  Layers3,
  Search,
} from "lucide-react";
import { DataState, External, Message, Panel, Status } from "../components/ui";
import { useData } from "../lib/query";
import type { Asset } from "../types";

export default function Catalog() {
  const catalog = useData<{ assets: Asset[]; description: string }>("/catalog");
  const [search, setSearch] = useState(""),
    [layer, setLayer] = useState("All layers"),
    [selected, setSelected] = useState<string | null>(null);
  const assets = catalog.data?.assets || [],
    layers = ["All layers", ...new Set(assets.map((a) => a.layer))];
  const filtered = assets.filter(
    (a) =>
      (layer === "All layers" || a.layer === layer) &&
      `${a.name} ${a.technology} ${a.description}`
        .toLowerCase()
        .includes(search.toLowerCase()),
  );
  const current = filtered.find((a) => a.id === selected) || filtered[0];
  return (
    <>
      <div className="section-banner">
        <BookOpen size={24} />
        <div>
          <strong>Know the story behind every dataset.</strong>
          <p>
            {assets.length || "No"} documented resources, their definitions and
            declared upstream relationships.
          </p>
        </div>
        <Status tone="muted">Curated metadata</Status>
      </div>
      <DataState
        pending={catalog.isPending}
        error={catalog.error}
        empty={!assets.length}
        message="The metadata catalog is empty."
      >
        <div className="catalog-toolbar">
          <label className="search-field">
            <Search size={17} />
            <input
              aria-label="Search catalog"
              placeholder="Search datasets, technologies, definitions…"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </label>
          <select
            aria-label="Filter catalog layer"
            value={layer}
            onChange={(e) => setLayer(e.target.value)}
          >
            {layers.map((l) => (
              <option key={l}>{l}</option>
            ))}
          </select>
          <span>{filtered.length} resources</span>
        </div>
        {!current ? (
          <div className="empty-search">No resources match this search.</div>
        ) : (
          <div className="catalog-layout">
            <nav className="asset-list" aria-label="Catalog resources">
              {filtered.map((asset) => (
                <button
                  className={`asset-item ${current.id === asset.id ? "active" : ""}`}
                  key={asset.id}
                  onClick={() => setSelected(asset.id)}
                >
                  <span className="asset-icon">
                    <Database size={17} />
                  </span>
                  <div>
                    <span>{asset.layer}</span>
                    <strong>{asset.name}</strong>
                    <small>{asset.technology}</small>
                  </div>
                  <ArrowUpRight size={15} />
                </button>
              ))}
            </nav>
            <div className="asset-detail">
              <Panel
                title={current.name}
                eyebrow={`${current.layer.toUpperCase()} · ${current.technology.toUpperCase()}`}
              >
                <p className="asset-description">{current.description}</p>
                <dl className="asset-facts">
                  <div>
                    <dt>Grain</dt>
                    <dd>{current.grain}</dd>
                  </div>
                  <div>
                    <dt>Update policy</dt>
                    <dd>{current.update}</dd>
                  </div>
                  <div>
                    <dt>Location</dt>
                    <dd className="mono">
                      {/^https?:\/\//.test(current.location) ? (
                        <External href={current.location}>
                          {current.location}
                        </External>
                      ) : (
                        current.location
                      )}
                    </dd>
                  </div>
                </dl>
                <h3 className="subsection-title">Declared upstream lineage</h3>
                <div className="lineage">
                  {current.inputs.length ? (
                    current.inputs.map((input) => (
                      <div className="lineage-source" key={input.asset}>
                        <Layers3 size={16} />
                        <div>
                          <strong>
                            {assets.find((a) => a.id === input.asset)?.name ||
                              input.asset}
                          </strong>
                          <span>{input.relation}</span>
                        </div>
                        <ArrowDown size={16} />
                      </div>
                    ))
                  ) : (
                    <p className="panel-note">
                      This resource has no declared upstream asset.
                    </p>
                  )}
                  <div className="lineage-target">
                    <Database size={17} />
                    {current.name}
                  </div>
                </div>
                <h3 className="subsection-title">Field dictionary</h3>
                {current.fields.length ? (
                  <div className="table-scroll">
                    <table>
                      <thead>
                        <tr>
                          <th>Field</th>
                          <th>Type</th>
                          <th>Meaning</th>
                          <th>Unit</th>
                        </tr>
                      </thead>
                      <tbody>
                        {current.fields.map((field) => (
                          <tr key={field.name}>
                            <td>
                              <code>{field.name}</code>
                            </td>
                            <td>{field.type}</td>
                            <td>{field.meaning}</td>
                            <td>{field.unit || "—"}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                ) : (
                  <p className="panel-note">
                    No field dictionary is declared for this resource.
                  </p>
                )}
              </Panel>
            </div>
          </div>
        )}
        <Message>
          The catalog is maintained in the repository. Declared relationships
          are not automatic discovery or complete execution-level lineage.
        </Message>
      </DataState>
    </>
  );
}

import { createContext, useContext } from "react";
import { useQuery } from "@tanstack/react-query";
import { getJson } from "./api";

export const AutoRefresh = createContext(false);
export function useData<T>(path: string, enabled = true) {
  const auto = useContext(AutoRefresh);
  return useQuery<T, Error>({
    queryKey: [path],
    queryFn: ({ signal }) => getJson<T>(path, signal),
    enabled,
    refetchInterval: auto ? 30_000 : false,
  });
}

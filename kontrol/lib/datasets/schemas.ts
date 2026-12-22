import { z } from 'zod'

export const Dataset = z
  .object({
    name: z.string(),
    title: z.string(),
    publisher_name: z.string().nullable(),
    publisher_country: z.string().nullable(),
    url: z.string().nullable().describe("The dataset's upstream URL from the catalog."),
    deprecated: z.boolean(),
    published_on: z.iso.date().nullable().describe("The catalog's coverage start for the dataset."),
  })
  .meta({ id: 'Dataset', description: 'A dataset as the OpenSanctions or KYB catalog describes it.' })
export type Dataset = z.infer<typeof Dataset>

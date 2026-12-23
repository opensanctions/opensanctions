import { fireEvent, render, screen } from '@testing-library/react'
import { expect, it, vi } from 'vitest'

import RolesDialog from '@/components/accounts/RolesDialog'

it('offers to save only once the roles differ, and says what the change adds and removes', async () => {
  const onSave = vi.fn()
  render(
    <RolesDialog
      account={{ name: 'ada@example.org', kind: 'user', roles: ['data-viewer', 'plan-editor'] }}
      pending={false}
      onSave={onSave}
      onHide={() => {}}
    />,
  )
  const save = await screen.findByRole('button', { name: 'Save roles' })

  expect(save).toBeDisabled()
  expect(screen.getByRole('status')).toHaveTextContent('No changes')

  fireEvent.click(screen.getByRole('checkbox', { name: /admin/ }))
  fireEvent.click(screen.getByRole('checkbox', { name: /plan-editor/ }))

  expect(screen.getByRole('status')).toHaveTextContent('Adds admin. Removes plan-editor')
  fireEvent.click(save)
  expect(onSave).toHaveBeenCalledWith(['data-viewer', 'admin'])
})

"""One message in a mail folder that its owner, the indexer, shares with alice.

https://learn.microsoft.com/en-us/graph/api/mailfolder-get
https://learn.microsoft.com/en-us/graph/api/mailfolder-list-messages
https://learn.microsoft.com/en-us/graph/api/resources/message
https://learn.microsoft.com/en-us/graph/api/singlevaluelegacyextendedproperty-get
https://learn.microsoft.com/en-us/graph/outlook-share-messages-folders

The message has a class and no sensitivity, hidden or private flag. Microsoft does not
document the answer for a message without any requested property, nor the status without a
share: the last page promises only "an error". This one is a 403.
"""

from urllib.parse import quote

from ._graph import IDS, graph
from ._provider import INDEXER

FOLDER = "AAMkAGVmMDEzMTM4LTZmYWUtNDdkNC1hMDZiLTU1OGY5OTZhYmY4OAAuAAAAAAAiQ8W967B7TKBjgx9rVEUR="
MESSAGE = "AAkALgAAAAAAHYQDEapmEc2byACqAC-EWg0AIiLKjG2I7E_Xv0_ys6MD0wAAGvliqQAAEA=="


def fixture(work, marker):
    folder = f"/v1.0/users/{IDS[INDEXER]}/mailFolders/{quote(FOLDER)}"
    message = {
        "id": MESSAGE,
        "parentFolderId": FOLDER,
        "isDraft": False,
        "changeKey": "CQAAABYAAACY4MQpaFz9SbqUDe4+bs88AACbyS4H",
        "subject": "Planning",
        "body": {"contentType": "text", "content": f"Notes {marker}\r\n"},
        "webLink": "https://outlook.office365.com/owa/?ItemID=" + quote(MESSAGE),
        "from": {"emailAddress": {"name": "Planning", "address": "planning@example.org"}},
        "toRecipients": [{"emailAddress": {"address": "team@example.org"}}],
        "ccRecipients": [],
        "sentDateTime": "2026-03-01T09:59:00Z",
        "receivedDateTime": "2026-03-01T10:00:00Z",
    }
    fields = {
        "$select": ",".join(message),
        "$expand": "singleValueExtendedProperties($filter=id eq 'Integer 0x0036'"
        " or id eq 'Boolean 0x10F4'"
        " or id eq 'String 0x001A'"
        " or id eq 'Boolean {00062008-0000-0000-C000-000000000046} Id 0x8506')",
        "$top": "25",
    }
    expanded = {"singleValueExtendedProperties": [{"id": "String 0x1a", "value": "IPM.Note"}]}
    return graph(
        {"mailbox_id": IDS[INDEXER], "folder_id": FOLDER},
        {
            folder: ({"$select": "id,isHidden"}, {"id": FOLDER, "isHidden": False}),
            folder + "/messages": (fields, {"value": [message | expanded]}),
        },
        denied=(403, "ErrorAccessDenied"),
    )

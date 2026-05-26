from enum import Enum

class parse_dates(Enum):
    usage_report = ['Enrollment Time','Class Start Time','Class End Time','Last Course Activity Time', 'Completion Time']
    user_filtering_exports = ['Join Date','Invitation Date','Latest Activity Date','Deleted Date']
    membership_report = ['Join Date', 'Invitation Date', 'Last Activity Time']
